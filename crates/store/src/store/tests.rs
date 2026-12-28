use trie_db::TrieDBNodeIterator;
use trie_db::node::{Node, Value};
mod faults;
pub(crate) mod finalization;
mod format;
pub(crate) mod history;
mod overlay;
pub(crate) mod recovery;
mod writes;

pub(crate) use crate::store::tests::faults::PowerLoss;

/// The process-wide logger registration.
static INSTALLED: std::sync::Once = std::sync::Once::new();

/// Whether the tests' logger writes records to stderr.
static STDERR: AtomicBool = AtomicBool::new(false);

/// The tests' logger: each record as one line, `LEVEL message`.
struct Lines;

impl log::Log for Lines {
    fn enabled(&self, _: &log::Metadata<'_>) -> bool {
        true
    }

    fn log(&self, record: &log::Record<'_>) {
        if STDERR.load(Ordering::Relaxed) {
            eprintln!("{} {}", record.level(), record.args());
        }
    }

    fn flush(&self) {}
}

/// Installs the tests' logger once per process and enables `level`.
pub(crate) fn install(level: log::LevelFilter) {
    if level == log::LevelFilter::Trace {
        STDERR.store(true, Ordering::Relaxed);
    }
    INSTALLED.call_once(|| log::set_logger(&Lines).unwrap());
    log::set_max_level(log::max_level().max(level));
}

thread_local! {
    static HELD: Arc<crate::state::NonCanonicalOverlay> =
        Arc::new(crate::state::NonCanonicalOverlay::default());
}

/// Each block's held handle in this thread's one held index, as a store's finality hands
/// them to its overlay.
fn held(blocks: &[Arc<crate::changes::Changes>]) -> Vec<crate::state::BlockOverlay> {
    let rows = HELD.with(Arc::clone);
    blocks
        .iter()
        .map(|changes| {
            crate::state::BlockOverlay::new(
                Arc::clone(&rows),
                Arc::clone(changes),
                Some(crate::nodes::head::tests::empty()),
            )
        })
        .collect()
}

/// A one-shot fault armed on one store.
type Fault = Box<dyn FnOnce() + Send>;

/// Per-store one-shot faults armed by tests.
#[derive(Default)]
pub(crate) struct Faults(Mutex<Vec<(Site, Fault)>>);

impl Faults {
    /// Arms `fault` to run once at the next pass through `site`.
    pub(crate) fn once<F: FnOnce() + Send + 'static>(&self, site: Site, fault: F) {
        self.0.lock().push((site, Box::new(fault)));
    }

    /// Runs the next fault armed for `site` outside the lock, if any.
    pub(crate) fn reach(&self, site: Site) {
        if let Some(fault) = self.take(site) {
            fault();
        }
    }

    fn take(&self, site: Site) -> Option<Fault> {
        let mut armed = self.0.lock();
        let index = armed.iter().position(|(at, _)| *at == site)?;
        Some(armed.remove(index).1)
    }
}

impl Store {
    /// Arms `fault` to run once at the next pass through `site`, as a panic or a pause there.
    pub(crate) fn inject(&self, site: Site, fault: impl FnOnce() + Send + 'static) {
        self.core.faults.once(site, fault);
    }

    pub(crate) fn replace_authorities(&self, authorities: AuthoritySet) {
        let mut next = self.core.facts();
        next.authorities = Arc::new(authorities);
        self.core.install(self.core.opened(next).unwrap());
    }

    pub(crate) fn commit_unfinalized(&self, write: WriteTransaction) -> Result<(), StoreError> {
        self.core.publish(write, self.core.facts(), Durability::Unflushed)
    }
}

#[derive(Debug)]
pub(crate) struct Io {
    #[expect(
        clippy::disallowed_types,
        reason = "redb writes on its own threads and the test reads the total"
    )]
    pub written: AtomicUsize,
    #[expect(
        clippy::disallowed_types,
        reason = "the test arms the pause that redb's read thread consumes"
    )]
    pub read: AtomicBool,
    pub backend: Mutex<FileBackend>,
    pub entered: std::sync::mpsc::SyncSender<()>,
    pub resume: Mutex<std::sync::mpsc::Receiver<()>>,
}

#[derive(Debug)]
struct Backend {
    io: Arc<Io>,
}

impl redb::StorageBackend for Backend {
    fn len(&self) -> std::io::Result<u64> {
        self.io.backend.lock().len()
    }
    fn read(&self, offset: u64, out: &mut [u8]) -> std::io::Result<()> {
        self.io.backend.lock().read(offset, out)?;
        // reason: the flag only hands the pause to the one reader that takes it; the channels order the rest.
        if self.io.read.swap(false, Ordering::SeqCst) {
            self.io.entered.send(()).unwrap();
            self.io.resume.lock().recv().unwrap();
        }
        Ok(())
    }
    fn set_len(&self, len: u64) -> std::io::Result<()> {
        self.io.backend.lock().set_len(len)
    }
    fn write(&self, offset: u64, data: &[u8]) -> std::io::Result<()> {
        self.io.backend.lock().write(offset, data)?;
        // reason: the total is read after the writes finish, so it needs no order with other memory.
        let _ = self.io.written.fetch_add(data.len(), Ordering::Relaxed);
        Ok(())
    }
    fn sync_data(&self) -> std::io::Result<()> {
        self.io.backend.lock().sync_data()
    }
}

pub(crate) fn with_backend(
    store: Arc<Store>,
) -> (Arc<Store>, Arc<Io>, std::sync::mpsc::Receiver<()>, std::sync::mpsc::SyncSender<()>) {
    store.commit_flushed(store.core.db.begin_write().unwrap(), store.core.facts()).unwrap();
    let path = store.core.shared.directory.join("paused.redb");
    let _ = fs::copy(store.core.shared.directory.join("store.redb"), &path).unwrap();
    let (entered, entering) = std::sync::mpsc::sync_channel(1);
    let (resume, resumed) = std::sync::mpsc::sync_channel(1);
    #[expect(
        clippy::disallowed_types,
        reason = "the counters start at rest for the test that reads them"
    )]
    let io = Arc::new(Io {
        written: AtomicUsize::new(0),
        read: AtomicBool::new(false),
        backend: Mutex::new(FileBackend {
            file: OpenOptions::new().read(true).write(true).open(&path).unwrap(),
            path,
            writes: crate::metrics::Writes::build(crate::sync::testing::observed).unwrap(),
        }),
        entered,
        resume: Mutex::new(resumed),
    });
    let db = Database::builder()
        .set_cache_size(0)
        .create_with_backend(Backend { io: Arc::clone(&io) })
        .unwrap();
    let Ok(mut store) = Arc::try_unwrap(store) else { panic!("one store owner") };
    drop(store.runtimes);
    let core = Arc::get_mut(&mut store.core).unwrap();
    core.db = Arc::new(Db::Writer(db));
    let published = core.facts();
    core.install(core.opened(published).unwrap());
    let chain = Arc::clone(&store.chain);
    #[expect(
        clippy::disallowed_types,
        reason = "the runtime cache keeps a weak handle to the store that owns it, so it cannot keep the store alive"
    )]
    let store = Arc::new_cyclic(|this| Store {
        runtimes: Arc::new(crate::runtime::Cache::new(&chain, Weak::clone(this))),
        ..store
    });
    (store, io, entering, resume)
}

/// Opens the store at `path` over the test chain, leaving the pruning undecided.
fn open_unpruned(path: &Path) -> Result<Arc<Store>, StoreError> {
    Store::open(
        path,
        chain(&[spec::small_genesis()]),
        None,
        Resources {
            hasher: crate::SeedableRandomState::fixed(),
            effects: crate::sync::testing::observed,
            budgets: Budgets::DEFAULT,
        },
        None,
        &crate::testing::RANDOMNESS,
    )
}

/// The installed history starts with the imported state, then one slot per successor.
pub(crate) fn seed_slots(
    store: &Store,
    write: &WriteTransaction,
    mut history: RangeInclusive<u32>,
) {
    let mut rows = write.open_table(METADATA).unwrap();
    let _ = rows.insert(HISTORY_HEAD, history.next().unwrap()).unwrap();
    let bytes: Vec<_> = history.flat_map(|number| u64::from(number).to_le_bytes()).collect();
    fs::write(store.core().shared.directory.join(block_times::FILE), &bytes).unwrap();
    let _ = rows.insert(block_times::CRC, crc32c::crc32c(&bytes)).unwrap();
}

/// Finalizes `header` through `authority` and commits it with an empty body.
fn commit_header(store: &Store, authority: &mut AuthoritySet, header: &Header) {
    let finalized = authority.advance(slice::from_ref(header), None).unwrap().unwrap();
    let _import_guard = store.import_lock().write();
    store
        .commit(
            Materialized::received(&store.state().unwrap(), header.clone(), Vec::new(), Vec::new())
                .unwrap(),
            shukuzo_test_support::history::empty_body(),
            finalized.justification(),
        )
        .unwrap();
}

/// The changes of block `number` with no rows.
fn empty_changes(number: u32) -> Arc<crate::changes::Changes> {
    Arc::new(
        crate::changes::Changes::try_new(number, StateVersion::V1, Vec::new(), Vec::new(), &[])
            .unwrap(),
    )
}

/// The changes of block `number` with one large row.
fn large_changes(number: u32) -> Arc<crate::changes::Changes> {
    Arc::new(
        crate::changes::Changes::try_new(
            number,
            StateVersion::V1,
            vec![(Vec::from(b"key"), Some(vec![0; 1 << 20]))],
            Vec::new(),
            &[],
        )
        .unwrap(),
    )
}

/// The changes of block `number` with one row holding the number.
fn numbered_changes(number: u32) -> Arc<crate::changes::Changes> {
    Arc::new(
        crate::changes::Changes::try_new(
            number,
            StateVersion::V1,
            vec![(Vec::from(b"key"), Some(Vec::from(number.to_le_bytes())))],
            Vec::new(),
            &[],
        )
        .unwrap(),
    )
}

/// Opens the store at `path` over `chain`, leaving the pruning undecided.
fn open_arc(path: &Path, chain: Arc<crate::chain::Request>) -> Arc<Store> {
    crate::testing::open(
        path,
        crate::chain::Request::from(chain),
        None,
        crate::sync::testing::observed,
    )
}

/// Opens the store at `path` over the test chain asking for `requested` blocks per file.
fn open_requested(path: &Path, requested: u32) -> Result<Arc<Store>, StoreError> {
    Store::open(
        path,
        crate::chain::tests::chain_with_blocks_per_file(&[spec::small_genesis()], requested),
        Some(Pruning::default()),
        Resources {
            hasher: crate::SeedableRandomState::fixed(),
            effects: crate::sync::testing::observed,
            budgets: Budgets::DEFAULT,
        },
        None,
        &crate::testing::RANDOMNESS,
    )
}

use core::sync::atomic::AtomicUsize;
use std::io::Read as _;

use hash_db::HashDB as _;
use sc_client_api::TrieCacheContext;
use sc_client_api::backend::{Backend as _, BlockImportOperation as _, NewBlockState};
use shukuzo_core::merkle::Key;
use shukuzo_core::merkle::testing::RawRow;
use shukuzo_test_support::{generated, spec};
use sp_core::Pair as _;
use sp_runtime::traits::{BlakeTwo256, Hash as _};
use sp_state_machine::{Backend as _, IterArgs};
use sp_trie::{LayoutV0, LayoutV1, MemoryDB, TrieConfiguration as _, TrieDBBuilder};

use super::*;
use crate::chain::tests::chain;
use crate::execution::Requests;
use crate::file::{File, Range, Storage};
use crate::finality::WarpSyncFragment;
pub(crate) use crate::store::backend::tests::{Signed, import, update_storage};

/// Whether the current publication is the only holder of every live identity: each one is
/// named by its catalogue and held once per record naming it, and once more per changes file
/// its range record names, so no reader or writer kept one.
pub(crate) fn only_published(store: &Store) -> bool {
    let published = store.core.published.load_full();
    let mut records = BTreeMap::<H256, usize>::new();
    for record in published.published.catalogue.values() {
        *records.entry(record.record().file.hash()).or_insert(0) += 1;
    }
    let pins = store.core.shared.pins.lock();
    pins.iter().all(|(hash, identity)| Some(&identity.strong_count()) == records.get(hash))
        && records.keys().all(|hash| pins.contains_key(hash))
}

/// Freezes the active generation, as its file range's end or its block count would.
pub(crate) fn freeze(store: &Store) {
    store.overlay.write().active = None;
}

/// The held handle of block `key`: a held or displaced block's, or a finalized one's in a
/// generation not yet drained.
pub(crate) fn handle(store: &Store, key: &crate::block::Key) -> Option<crate::state::BlockOverlay> {
    let crate::block::Key { number, hash } = *key;
    if let Some(block) = store.tree.read().get(&H256(hash)) {
        return block.state.as_ref().map(|(held, _)| held.overlay.clone());
    }
    let generations = store.overlay.read().generations.clone();
    generations
        .iter()
        .flat_map(|LiveGeneration { ordinal: _, blocks: _, generation }| generation.handles())
        .find(|handle| handle.number() == number)
}

/// Freezes the active generation, then drains the oldest frozen one alone.
pub(crate) fn drain(store: &Store) {
    freeze(store);
    let oldest = store
        .overlay
        .read()
        .frozen()
        .next()
        .map(|LiveGeneration { ordinal: _, blocks, generation: _ }| *blocks.end());
    let closing = store.closing.lock();
    assert!(store.drain(&closing, oldest).unwrap());
}

/// A database file's failed read or write reaches redb's error with its operation, its path
/// and its cause, as a full disk fails a write.
#[test]
fn database_file_errors_are_exact() {
    let directory = shukuzo_test_utils::directory::scratch();
    let path = directory.path().join("store.redb");
    fs::write(&path, [0; 8]).unwrap();
    let cause = fs::File::open(&path).unwrap().write_all_at(&[1], 0).unwrap_err();
    let backend = FileBackend {
        file: fs::File::open(&path).unwrap(),
        path: path.clone(),
        writes: crate::metrics::Writes::build(crate::sync::testing::observed).unwrap(),
    };
    let error = redb::StorageBackend::write(&backend, 0, &[1]).unwrap_err();
    assert_eq!(error.kind(), cause.kind());
    assert_eq!(format!("{error}"), format!("write {}: {cause}", path.display()));
    let mut output = [0; 9];
    let read_cause = fs::File::open(&path).unwrap().read_exact_at(&mut output, 0).unwrap_err();
    let read_error = redb::StorageBackend::read(&backend, 0, &mut output).unwrap_err();
    assert_eq!(read_error.kind(), read_cause.kind());
    assert_eq!(format!("{read_error}"), format!("read {}: {read_cause}", path.display()));
}

/// The close signal follows redb's own close: at every synchronization of the database
/// while the last owner drops, which redb's shutdown flush makes, the store is not yet closed
/// and its head unpublished; then both are, with the committed head.
#[test]
fn closed_follows_the_database_close() {
    let directory = shukuzo_test_utils::directory::scratch();
    let store = open_unpruned(directory.path()).unwrap();
    let closed = store.closed();
    let database = directory.path().join("store.redb");
    let seen = Arc::new(Mutex::new(Vec::new()));
    let observer: crate::sync::testing::Observer = {
        let (closed, seen) = (closed.clone(), Arc::clone(&seen));
        Arc::new(move |_, path, _| {
            if path == database {
                seen.lock()
                    .push((closed.wait(core::time::Duration::ZERO), closed.head().is_some()));
            }
        })
    };
    let observing = crate::sync::testing::observe(directory.path(), observer);
    drop(store);
    drop(observing);
    let seen = seen.lock();
    assert!(!seen.is_empty(), "redb synchronized nothing as it closed");
    assert!(
        seen.iter().all(|&observed| observed == (false, false)),
        "the store was closed before redb closed: {seen:?}"
    );
    assert!(closed.wait(core::time::Duration::ZERO));
    assert_eq!(closed.head().unwrap().unwrap(), None);
}

#[test]
fn opening_uses_only_the_recorded_file_range_length() {
    let directory = shukuzo_test_utils::directory::scratch();
    let document = spec::small(&[spec::small_genesis()]);
    let mut declared: serde_json::Value = serde_json::from_slice(&document).unwrap();
    declared["shukuzo"]["blocksPerFile"] = serde_json::json!(64);
    let created = open_arc(
        directory.path(),
        Arc::new(
            crate::chain::Request::try_new(
                &serde_json::to_vec(&declared).unwrap(),
                &shukuzo_test_support::runtime::executor(),
                None,
                None,
            )
            .unwrap()
            .0,
        ),
    );
    assert_eq!(created.chain().blocks_per_file(), 64);
    declared["shukuzo"]["blocksPerFile"] = serde_json::json!(33);
    assert!(matches!(
        crate::chain::Request::try_new(
            &serde_json::to_vec(&declared).unwrap(),
            &shukuzo_test_support::runtime::executor(),
            None,
            None
        ),
        Err(StoreError::InvalidBlocksPerFile)
    ));
    let identity = created.chain().identity(0);
    drop(created);
    let request = Arc::new(
        crate::chain::Request::try_new(
            &document,
            &shukuzo_test_support::runtime::executor(),
            None,
            None,
        )
        .unwrap()
        .0,
    );
    assert_eq!(request.identity(0), identity);
    assert_eq!(request.requested_blocks_per_file(), None);
    let opened = open_arc(directory.path(), Arc::clone(&request));
    assert_eq!(opened.chain().blocks_per_file(), 64);
    assert_eq!(
        request.requested_blocks_per_file(),
        None,
        "opening keeps the undecided request separate from the store"
    );
}

#[test]
fn file_range_length_is_fixed_before_existing_store_recovery() {
    for length in [32, 64, 96, 4096] {
        let directory = shukuzo_test_utils::directory::scratch();
        let store = open_requested(directory.path(), length).unwrap();
        assert_eq!(store.chain().blocks_per_file(), length);
        let version = store
            .core
            .db
            .begin_read()
            .unwrap()
            .open_table(VERSION)
            .unwrap()
            .get(())
            .unwrap()
            .unwrap()
            .value();
        assert_eq!(
            version,
            crate::format::STORE,
            "a file range length does not change format identity"
        );
        let encoded = Vec::from(
            store
                .core
                .db
                .begin_read()
                .unwrap()
                .open_table(CHAIN)
                .unwrap()
                .get(0)
                .unwrap()
                .unwrap()
                .value(),
        );
        let recorded: u32 = parity_scale_codec::Decode::decode(&mut encoded.as_slice()).unwrap();
        assert_eq!(recorded, length);
        drop(store);
        let pending = directory.path().join("pending");
        fs::create_dir_all(&pending).unwrap();
        let marker = pending.join("before-recovery");
        fs::write(&marker, b"unrecovered").unwrap();
        let error = open_requested(directory.path(), length + limits::SEGMENT_BLOCKS)
            .expect_err("reopen must refuse a different range length");
        assert_eq!(error.kind(), crate::ErrorKind::Request);
        assert!(
            matches!(error, StoreError::BlocksPerFileMismatch { stored } if stored == length),
            "{error:?}"
        );
        assert_eq!(
            error.to_string(),
            format!(
                "store keeps files of {length} blocks; declare blocksPerFile {length} in the chain spec's shukuzo section, or omit it"
            )
        );
        assert_eq!(fs::read(&marker).unwrap(), b"unrecovered");
        let reopened = open_requested(directory.path(), length).unwrap();
        assert!(!pending.exists());
        assert_eq!(reopened.chain().blocks_per_file(), length);
        assert_eq!(reopened.head(), None);
        let read = reopened.core.db.begin_read().unwrap();
        assert_eq!(read.open_table(CHAIN).unwrap().get(0).unwrap().unwrap().value(), encoded);
    }
}

#[test]
fn minimum_blocks_per_file_prepares_a_bounded_finality_batch() {
    let blocks_per_file = limits::SEGMENT_BLOCKS;
    let mut overlay = GenerationQueue::new(Arc::new(Event::new()), blocks_per_file);
    let unfinalized = u32::try_from(limits::UNFINALIZED_BLOCKS).unwrap();
    let (first_next, first_replacement) = overlay.prepare(&held(&[empty_changes(0)])).unwrap();
    overlay.install(first_next, first_replacement);
    let batch: Vec<_> = (1..=unfinalized).map(empty_changes).collect();
    let (batch_next, batch_replacement) = overlay.prepare(&held(&batch)).unwrap();
    assert_eq!(overlay.generations.len(), 1, "preparation does not publish");
    overlay.install(batch_next, batch_replacement);
    assert_eq!(overlay.generations.len(), 33);
    for (index, LiveGeneration { ordinal: _, blocks: range, generation: _ }) in
        overlay.generations.iter().enumerate()
    {
        let start = u32::try_from(index).unwrap() * blocks_per_file;
        assert_eq!(*range, start..=(start + blocks_per_file - 1).min(unfinalized));
    }
    assert!(!overlay.admitted(1).unwrap(), "later work waits for draining");
}

#[test]
#[expect(
    clippy::disallowed_methods,
    reason = "the test owns the reader thread that holds a root across finality and drain."
)]
fn reader_holding_a_root_still_bounds_the_overlay() {
    let entry = Entry::Main(Entry::of(b"a").into_owned());
    let mut overlay = GenerationQueue::new(Arc::new(Event::new()), limits::SEGMENT_BLOCKS);
    let (first_next, first_replacement) =
        overlay.prepare(&held(&[crate::generation::tests::changes(0)])).unwrap();
    overlay.install(first_next, first_replacement);
    let LiveGeneration { ordinal, blocks: _, generation } =
        overlay.generations.front().cloned().unwrap();
    #[expect(
        clippy::disallowed_types,
        reason = "the reader thread and the test meet at two points that no channel orders"
    )]
    let (parked, release) = (std::sync::Barrier::new(2), std::sync::Barrier::new(2));
    let (parked, release) = (&parked, &release);
    std::thread::scope(|scope| {
        // Only the reader holds the generation: the overlay keeps none once drained.
        let reader = scope.spawn(move || {
            generation
                .ordered_next(
                    Some(&entry),
                    None,
                    0..=0,
                    None,
                    crate::generation::Direction::Forward,
                    |_, _, _| {
                        let _ = parked.wait();
                        let _ = release.wait();
                        Ok(())
                    },
                )
                .unwrap()
        });
        let _ = parked.wait();
        let (successor, successor_root) =
            overlay.prepare(&held(&[crate::generation::tests::changes(1)])).unwrap();
        assert!(successor_root.is_some(), "finality installs a successor root");
        overlay.install(successor, successor_root);
        overlay.active = None;
        overlay.drained(ordinal);
        let (last_next, last_replacement) =
            overlay.prepare(&held(&[crate::generation::tests::changes(2)])).unwrap();
        overlay.install(last_next, last_replacement);
        overlay.active = None;
        // The reader is released before any assertion, so a failure never leaves it parked.
        let admitted = overlay.admitted(1);
        let _ = release.wait();
        assert_eq!(reader.join().unwrap(), crate::generation::tests::Lookup::Found(()));
        assert!(
            !admitted.unwrap(),
            "a reader's replaced root keeps its drained generation borrowed"
        );
    });
    assert!(overlay.admitted(1).unwrap());
}

#[test]
fn archive_coverage_survives_empty_generations_drain_and_reopen() {
    let directory = shukuzo_test_utils::directory::scratch();
    let state = vec![
        (Vec::from(sp_storage::well_known_keys::CODE), runtime_code()),
        (Vec::from(b"a"), Vec::from(b"one")),
        (Vec::from(b"b"), Vec::from(b"two")),
    ];
    let root = BlakeTwo256::trie_root(state.clone(), StateVersion::V1);
    let headers = shukuzo_test_support::history::chain(0, H256::zero(), [root; 10]);
    let forks: Vec<_> = headers
        .iter()
        .enumerate()
        .map(|(at, header)| spec::fork(u64::try_from(at).unwrap(), (header.hash(), header.number)))
        .collect();
    let store = open(directory.path(), &forks);
    assert!(!testing::archive_history_complete(&store).unwrap());
    assert!(store.head().is_none());
    let mut authority = store.chain().authority_set();
    let finalized = authority.advance(&headers[..1], None).unwrap().unwrap();
    {
        let _import_guard = store.import_lock().write();
        let _ = store
            .bootstrap(
                state.into_iter().map(|(key, value)| {
                    let hashed = value.len() >= 33;
                    Ok(Row { child: None, key, value: StorageBytes { hashed, bytes: value } })
                }),
                finalized.header(),
                None,
            )
            .unwrap();
    }
    assert!(testing::archive_history_complete(&store).unwrap());
    assert_eq!(
        (store.head().unwrap().0, store.first_complete_block(), store.window().start),
        (0, Some(0), 0)
    );
    {
        let _closing_guard = store.import_lock().upgradable_read();
        assert_eq!(store.close().unwrap(), Some(0..=0));
    }
    for (number, header) in headers.iter().enumerate().skip(1).take(8) {
        let block = u32::try_from(number).unwrap();
        commit_header(&store, &mut authority, header);
        assert_eq!(
            (store.head().unwrap().0, store.first_complete_block(), store.window().start),
            (block, Some(0), 0)
        );
        assert!(testing::archive_history_complete(&store).unwrap());
        let published = store.core.published.load_full();
        assert_eq!(published.published.generations.len(), 1);
        assert_eq!(published.published.generations[0].blocks, block..=block);
        drop(published);
        // reason: early freezing avoids `limits::SEGMENT_BLOCKS` empty commits while keeping the
        // real generation, its complete Changes and range, and the production drain writer.
        store.overlay.write().active = None;
        let closing = store.closing.lock();
        assert!(store.drain(&closing, None).unwrap());
        assert!(store.core.published.load().published.generations.is_empty());
        assert!(testing::archive_history_complete(&store).unwrap());
    }
    drop(store);
    let reopened = open(directory.path(), &forks);
    assert!(testing::archive_history_complete(&reopened).unwrap());
    commit_header(&reopened, &mut authority, &headers[9]);
    assert!(testing::archive_history_complete(&reopened).unwrap());
    assert_eq!(reopened.core.published.load().published.generations.len(), 1);
    drop(reopened);
    let reopened_again = open(directory.path(), &forks);
    assert_eq!(reopened_again.core.published.load().published.generations.len(), 1);
    assert!(testing::archive_history_complete(&reopened_again).unwrap());
}

/// Generations freeze by block count alone: one batch of large blocks spanning more than two
/// `limits::SEGMENT_BLOCKS` and a file boundary freezes at each count boundary and at the file
/// boundary, whatever their bytes.
#[test]
fn generations_freeze_by_count_across_a_batch_and_a_file_boundary() {
    let overlay = GenerationQueue::new(Arc::new(Event::new()), 128);
    let boundary = overlay.blocks_per_file;
    let first = boundary - 2 * limits::SEGMENT_BLOCKS - 10;
    let last = boundary + 20;
    let batch: Vec<_> = (first..=last).map(large_changes).collect();
    let (next, _) = overlay.prepare(&held(&batch)).unwrap();
    let ranges: Vec<_> = next
        .generations
        .iter()
        .map(|LiveGeneration { ordinal: _, blocks: range, generation: _ }| range.clone())
        .collect();
    assert_eq!(
        ranges,
        [
            first..=boundary - 2 * limits::SEGMENT_BLOCKS - 1,
            boundary - 2 * limits::SEGMENT_BLOCKS..=boundary - limits::SEGMENT_BLOCKS - 1,
            boundary - limits::SEGMENT_BLOCKS..=boundary - 1,
            boundary..=last,
        ]
    );
    assert_eq!(next.active, Some(3));
    assert!(
        next.generations.iter().take(3).all(
            |LiveGeneration { ordinal: _, blocks: _, generation }| generation
                .source()
                .is_some_and(|source| !source.changes().is_empty())
        ),
        "each frozen generation keeps its payloads"
    );
}

#[test]
fn overlay_preparation_preserves_live_roots_ranges_and_ordinals_until_install() {
    let mut overlay = GenerationQueue::new(Arc::new(Event::new()), 128);
    let start = limits::SEGMENT_BLOCKS - 3;
    let (first_next, first_replacement) =
        overlay.prepare(&held(&[numbered_changes(start)])).unwrap();
    overlay.install(first_next, first_replacement);
    let original = Arc::clone(&overlay.generations[0].generation);
    let original_payloads = original.source().map(|source| source.changes().len());
    let entry = Entry::Main(Entry::of(b"key").into_owned());
    let read = |generation: &crate::generation::Generation, through| {
        generation
            .ordered_next(
                Some(&entry),
                None,
                start..=through,
                None,
                crate::generation::Direction::Reverse,
                |_, block, _| Ok(block),
            )
            .unwrap()
    };
    let batch = [
        numbered_changes(start + 1),
        numbered_changes(start + 2),
        numbered_changes(start + 3),
        numbered_changes(start + 4),
    ];
    let (next, replacement) = overlay.prepare(&held(&batch)).unwrap();
    assert_eq!(next.generations.len(), 2);
    assert_eq!(next.generations[0].blocks, start..=start + 2);
    assert_eq!(next.generations[1].blocks, start + 3..=start + 4);
    assert_eq!(next.active, Some(1));
    assert_eq!(next.next, 2);
    assert_eq!(overlay.generations.len(), 1);
    assert_eq!(overlay.generations[0].blocks, start..=start);
    assert_eq!(overlay.active, Some(0));
    assert_eq!(overlay.next, 1);
    assert_eq!(original.source().map(|source| source.changes().len()), original_payloads);
    assert_eq!(read(&original, start + 2), crate::generation::tests::Lookup::Found(start));
    assert_eq!(
        read(&replacement.as_ref().unwrap().candidate, start + 2),
        crate::generation::tests::Lookup::Found(start + 2)
    );
    // Dropping an unpublished candidate leaves the live overlay unchanged.
    drop(replacement);
    drop(next);
    assert_eq!(original.source().map(|source| source.changes().len()), original_payloads);
    assert_eq!(overlay.generations[0].blocks, start..=start);
    let (installed, installed_replacement) = overlay.prepare(&held(&batch)).unwrap();
    overlay.install(installed, installed_replacement);
    assert!(Arc::ptr_eq(&original, &overlay.generations[0].generation));
    assert_eq!(overlay.generations[0].blocks, start..=start + 2);
    assert_eq!(read(&original, start + 2), crate::generation::tests::Lookup::Found(start + 2));
    assert_eq!(
        read(&overlay.generations[1].generation, start + 4),
        crate::generation::tests::Lookup::Found(start + 4)
    );
}

/// The number of acquisitions waiting out the claim.
pub(crate) fn waiting(store: &Store) -> usize {
    store.core.leases.held.lock().waiting
}

/// Waits until `count` acquisitions wait out the claim; the test runner's timeout bounds it.
pub(crate) fn queued(store: &Store, count: usize) {
    while waiting(store) != count {
        std::thread::yield_now();
    }
}

/// A remover that fails after it took `claim`.
fn remove_aborted(claim: Claim) -> Result<(), StoreError> {
    let _claim_guard = claim;
    Err(crate::error::access(Path::new("removed"))(std::io::Error::from(
        std::io::ErrorKind::PermissionDenied,
    )))
}

/// A remover that unwinds after it took `claim`.
#[expect(
    clippy::disallowed_methods,
    reason = "the test proves a remover that unwinds still wakes its waiters"
)]
fn remove_unwinding(claim: Claim) -> std::thread::Result<()> {
    std::panic::catch_unwind(core::panic::AssertUnwindSafe(|| {
        let _claim_guard = claim;
        panic!("the remover unwinds");
    }))
}

/// A claim's guard drops on a remover's error and on its unwind; either way every waiting
/// acquisition wakes and leases.
#[test]
#[expect(
    clippy::disallowed_methods,
    reason = "the test owns the remover and the acquisitions that wait for it"
)]
fn aborted_removal_wakes_its_waiters() {
    let directory = shukuzo_test_utils::directory::scratch();
    let store = open(directory.path(), &[spec::small_genesis()]);
    for unwind in [false, true] {
        let claim = store.core.claim_below(u32::MAX).expect("no lease exists");
        std::thread::scope(|scope| {
            let waiters: Vec<_> = (0..3)
                .map(|number| {
                    let shared = &store;
                    scope.spawn(move || shared.core.lease(number).number)
                })
                .collect();
            queued(&store, 3);
            if unwind {
                assert!(remove_unwinding(claim).is_err());
            } else {
                assert!(remove_aborted(claim).is_err());
            }
            let mut numbers: Vec<_> =
                waiters.into_iter().map(|waiter| waiter.join().unwrap()).collect();
            numbers.sort_unstable();
            assert_eq!(numbers, [0, 1, 2]);
        });
        assert_eq!(waiting(&store), 0);
        assert!(store.core.leased().is_none());
    }
}

/// Removers that retry back to back never claim while an acquisition waits: each waiter leases
/// after the one claimed commit it found.
#[test]
#[expect(
    clippy::disallowed_methods,
    reason = "the test owns the acquisitions that queue behind each claim"
)]
fn removers_cannot_starve_acquisition() {
    let directory = shukuzo_test_utils::directory::scratch();
    let store = &open(directory.path(), &[spec::small_genesis()]);
    for round in 0..16 {
        let claim = store.core.claim_below(u32::MAX).expect("no lease exists between rounds");
        std::thread::scope(|scope| {
            let (leased, lease) = std::sync::mpsc::sync_channel(0);
            let (done, finish) = std::sync::mpsc::sync_channel::<()>(0);
            let waiter = scope.spawn(move || {
                let held = store.core.lease(round);
                leased.send(()).unwrap();
                finish.recv().unwrap();
                drop(held);
            });
            queued(store, 1);
            drop(claim);
            // reason: the woken acquisition counts as waiting until it leases, so a remover
            // retrying at once finds it either waiting or leased.
            assert!(store.core.claim_below(u32::MAX).is_none(), "a queued lease goes first");
            lease.recv().unwrap();
            assert!(store.core.claim_below(u32::MAX).is_none(), "a lease blocks the claim");
            done.send(()).unwrap();
            waiter.join().unwrap();
        });
    }
    assert!(store.core.claim_below(u32::MAX).is_some());
}

/// A claim over the blocks below a window's first block meets only their leases: a lease
/// below it refuses the claim and waits for its drop, a lease at or above it neither.
#[test]
#[expect(
    clippy::disallowed_methods,
    reason = "the test owns the acquisition that waits for the claim"
)]
fn a_claim_below_a_block_meets_only_the_leases_below_it() {
    let directory = shukuzo_test_utils::directory::scratch();
    let store = &open(directory.path(), &[spec::small_genesis()]);
    let at = store.core.lease(8);
    let below = store.core.lease(7);
    assert!(store.core.claim_below(8).is_none(), "a lease below refuses it");
    drop(below);
    let claim = store.core.claim_below(8).expect("only a lease at the block");
    let above = store.core.lease(9);
    assert_eq!(waiting(store), 0, "a lease above waits for nothing");
    std::thread::scope(|scope| {
        let waiter = scope.spawn(move || store.core.lease(7).number);
        queued(store, 1);
        drop(claim);
        assert_eq!(waiter.join().unwrap(), 7);
    });
    drop((at, above));
    assert!(store.core.claim_below(8).is_some());
}

/// The range record names exactly the catalogue's changes rows, by the file range of their
/// first block and their entry, oldest first: overlapping files and segments alike. A row
/// published again at its key replaces its file there, a removed row leaves it, and an entry
/// or a range left with no file leaves the record.
#[test]
fn range_record_names_exactly_the_catalogue_changes_rows() {
    let directory = shukuzo_test_utils::directory::scratch();
    let store = open(directory.path(), &[spec::small_genesis()]);
    let per_file = store.chain().blocks_per_file();
    let mut next = store.core.facts();
    let [entry_a, entry_b] = [&b"a"[..], b"b"].map(|key| Entry::Main(Entry::of(key).into_owned()));
    let named = |published: &Published| {
        let mut named = Vec::new();
        for range in 0..=1 {
            for entry in [&entry_a, &entry_b] {
                for file in published.catalogue.sources(entry, range..=range) {
                    let ((kind, from), kept) = file.row();
                    assert_eq!(kind, &changes_of(entry));
                    named.push((range, *from, kind.clone(), kept.record().clone()));
                }
            }
        }
        named.sort_unstable_by(|left, right| {
            (left.0, &left.2, left.1).cmp(&(right.0, &right.2, right.1))
        });
        named
    };
    let catalogued = |published: &Published| {
        let mut rows: Vec<_> = published
            .catalogue
            .iter()
            .filter(|((kind, _), _)| matches!(kind, Kind::Storage(Storage::Changes(_))))
            .map(|((kind, from), kept)| {
                (from / per_file, *from, kind.clone(), kept.record().clone())
            })
            .collect();
        rows.sort_unstable_by(|left, right| {
            (left.0, &left.2, left.1).cmp(&(right.0, &right.2, right.1))
        });
        rows
    };
    for (key, record) in [
        ((changes_of(&entry_a), 3), row_named(b"a from 3", Range::Changes(3..=per_file - 1))),
        ((changes_of(&entry_a), 1), row_named(b"a from 1", Range::Changes(1..=per_file - 1))),
        (
            (changes_of(&entry_b), per_file),
            row_named(b"b segment", Range::Segment(per_file..=per_file + 1)),
        ),
        (
            (changes_of(&entry_b), per_file + 2),
            row_named(b"b next", Range::Segment(per_file + 2..=per_file + 3)),
        ),
        (
            (changes_of(&entry_a), per_file),
            row_named(b"a range 1", Range::Changes(per_file..=2 * per_file - 1)),
        ),
        (
            (Kind::Storage(Storage::Snapshot(entry_a.clone())), per_file - 1),
            row_named(b"a snapshot", Range::Snapshot(per_file - 1)),
        ),
    ] {
        next.insert(&store.core, &key, &record).unwrap();
        assert_eq!(named(&next), catalogued(&next));
    }
    assert_eq!(named(&next).len(), 5);
    assert_eq!(range_froms(&next, 0, &entry_a), [1, 3]);
    assert_eq!(range_froms(&next, 1, &entry_b), [per_file, per_file + 2]);
    let again = row_named(b"a from 3 again", Range::Changes(3..=per_file - 1));
    next.insert(&store.core, &(changes_of(&entry_a), 3), &again).unwrap();
    assert_eq!(named(&next), catalogued(&next));
    assert_eq!(named(&next).len(), 5);
    next.remove(&(changes_of(&entry_b), per_file));
    assert_eq!(named(&next), catalogued(&next));
    assert_eq!(range_froms(&next, 1, &entry_b), [per_file + 2]);
    for key in [(changes_of(&entry_a), 1), (changes_of(&entry_a), 3)] {
        next.remove(&key);
        assert_eq!(named(&next), catalogued(&next));
    }

    assert!([&entry_a, &entry_b].into_iter().all(|entry| range_froms(&next, 0, entry).is_empty()));
    next.remove(&(changes_of(&entry_b), per_file + 2));
    assert_eq!(
        [&entry_a, &entry_b]
            .into_iter()
            .filter(|entry| !range_froms(&next, 1, entry).is_empty())
            .count(),
        1,
        "the range keeps the entry with a file"
    );
    next.remove(&(changes_of(&entry_a), per_file));
    assert_eq!(named(&next), []);
    assert_eq!(named(&next), catalogued(&next));
}

/// The first blocks of the files that `published` lists under `entry` for the range `range`.
fn range_froms(published: &Published, range: u32, entry: &Entry) -> Vec<u32> {
    let sources = import::history::point::sources(&published.catalogue, entry, range);
    sources.map(|file| file.row().0.1).collect()
}

/// The kind of the changes file of `entry`.
fn changes_of(entry: &Entry) -> Kind {
    Kind::Storage(Storage::Changes(entry.clone()))
}

/// A files row of the file `name` over `range`.
fn row_named(name: &[u8], range: Range) -> Record {
    Record {
        file: File::import(&mut &name[..]).unwrap(),
        range,
        crc: 0,
        writes: file::LogicalWrites::default(),
    }
}

/// A range covering the whole history adds the same small charge as its catalogue grows.
#[test]
fn capture_charge_stays_bounded_as_the_catalogue_grows() {
    let directory = shukuzo_test_utils::directory::scratch();
    let store = open(directory.path(), &[spec::small_genesis()]);
    let genesis = store.chain().genesis();
    let entry = Entry::Main(Key::Prefix([7; 32]));
    let kind = changes_of(&entry);
    let per_file = store.chain().blocks_per_file();
    let limit = 64 << 20;
    let budget = Arc::new(shukuzo_core::memory::Budget::try_new(limit).unwrap());
    let mut charges = Vec::new();
    let mut previous = 0;

    for files in [1_000_u32, 10_000, 110_000] {
        let mut facts = store.core.facts();
        for range in previous..files {
            let from = range * per_file;
            let row = row_named(&from.to_le_bytes(), Range::Changes(from..=from + per_file - 1));
            facts.insert(&store.core, &(kind.clone(), from), &row).unwrap();
        }
        previous = files;
        let mut header = genesis.clone();
        header.number = files * per_file - 1;
        let head = Finalized::retained(&header, &header.hash(), None);
        let publication = store
            .core
            .publication(
                facts,
                store.core.identifier().unwrap(),
                store.core.db.begin_read().unwrap(),
            )
            .unwrap();
        store.core.install(publication);
        let inputs = [import::Requested {
            entries: BTreeSet::from([entry.clone()]),
            blocks: 0..=header.number,
        }];
        let held = store.read_view().history(&head, &inputs, Some(&budget)).unwrap();
        charges.push(limit - budget.remaining());
        drop(held);
        assert_eq!(budget.remaining(), limit);
    }

    assert_eq!(charges, [charges[0]; 3]);
    assert!(charges[0] <= 256 << 10, "{charges:?}");
}

#[test]
fn failed_commit_keeps_the_last_publication() {
    let directory = shukuzo_test_utils::directory::scratch();
    let child = ChildInfo::new_default(b"latched");
    let signed = Signed::bootstrapped(vec![(
        Some(child.clone()),
        vec![(Vec::from(b"held"), Some(vec![3; 40]))],
    )]);
    let (store, io, _, _) = with_backend(signed.open(directory.path(), None));
    let code = Some(runtime_code());
    assert_eq!(store.state().unwrap().storage(sp_storage::well_known_keys::CODE).unwrap(), code);
    let write = store.core.db.begin_write().unwrap();
    let _ = write
        .open_table(blockchain::AUX)
        .unwrap()
        .insert(b"committed".as_slice(), b"value".as_slice())
        .unwrap();
    let mut backend = io.backend.lock();
    backend.file = fs::File::open(&backend.path).unwrap();
    drop(backend);
    let published = store.core.published.load_full();
    assert!(store.commit_unfinalized(write).is_err());
    assert!(Arc::ptr_eq(&published, &store.core.published.load_full()));
    let state = store.state().unwrap();
    // reason: the flat rows are the state database's, which the chain database's failed
    // write never touched: a table no read opened before the failure still answers.
    assert_eq!(state.storage(sp_storage::well_known_keys::CODE).unwrap(), code);
    assert_eq!(state.child_storage(&child, b"held").unwrap(), Some(vec![3; 40]));
    assert!(store.core.db.begin_write().is_err());
}

#[test]
fn failed_import_batch_ends_store_progress_with_its_error() {
    let directory = shukuzo_test_utils::directory::scratch();
    let signed = Signed::new();
    let (store, io, _, _) = with_backend(signed.open(directory.path(), None));
    let write = store.core.db.begin_write().unwrap();
    let _ = write
        .open_table(blockchain::AUX)
        .unwrap()
        .insert(b"batch".as_slice(), b"value".as_slice())
        .unwrap();
    store.commit_unfinalized(write).unwrap();
    let published = store.core.published.load_full();
    refuse_writes(&io);
    let error = store.finish_import_batch(2).unwrap_err();
    assert!(Arc::ptr_eq(&published, &store.core.published.load_full()));
    let waited = store.changed().unwrap_err();
    assert_eq!(waited.kind(), error.kind());
    let (StoreError::ProgressClosed(waited), StoreError::ProgressClosed(error)) = (waited, error)
    else {
        panic!("a failed flush ends the store's progress with its own failure");
    };
    assert!(Arc::ptr_eq(&waited, &error));
}

enum Commit {
    Head,
    Revert,
    Aux,
    Slot,
}

#[test]
fn failed_commits_end_progress_without_publishing_a_new_head() {
    for (commit, count) in
        [(Commit::Head, 2), (Commit::Revert, 2), (Commit::Aux, 0), (Commit::Slot, 1)]
    {
        let directory = shukuzo_test_utils::directory::scratch();
        let chain = Signed::new();
        let store = chain.open(directory.path(), None);
        let held = backend::tests::held_chain(&chain, &store, count);
        let head = store.head();
        let (store, io, _, _) = with_backend(store);
        let best = || {
            let info = sp_blockchain::HeaderBackend::info(&*store);
            (info.best_number, info.best_hash)
        };
        let before = best();
        refuse_writes(&io);
        match commit {
            Commit::Head => {
                assert_eq!(before, (held[1].number, held[1].hash()));
                let mut operation = store.begin_operation().unwrap();
                operation.mark_head(held[0].hash()).unwrap();
                ended_with(&store, &store.commit_operation(operation).unwrap_err());
            }
            Commit::Revert => ended_with(&store, &store.revert(1, false).unwrap_err()),
            Commit::Aux => {
                let pair = (b"key".as_slice(), b"value".as_slice());
                let error = sc_client_api::AuxStore::insert_aux(&*store, [&pair], []).unwrap_err();
                ended_with(&store, &error);
            }
            Commit::Slot => {
                let error = backend::tests::finalize(
                    &store,
                    &[&held[0]],
                    chain.justify(&held[0]),
                    Vec::new(),
                )
                .unwrap_err();
                ended_with(&store, &error);
            }
        }
        assert_eq!(best(), before);
        assert_eq!(store.head(), head);
    }
}

/// Makes every later write to the database `io` backs fail, as a disk that refuses writes does.
pub(crate) fn refuse_writes(io: &Io) {
    let mut backend = io.backend.lock();
    backend.file = fs::File::open(&backend.path).unwrap();
}

/// Asserts that a write's failed storage, returned as `error`, ended `store`'s progress: the
/// store's end is that failure and every wait returns it.
pub(crate) fn ended_with<E: core::error::Error + 'static>(store: &Store, error: &E) {
    let Err(StoreError::ProgressClosed(waited)) = store.changed() else {
        panic!("a failed write ends the store's progress with its own failure: {error:?}");
    };
    let Some(End::Failed(ended)) = store.ended() else {
        panic!("the store's end is the failed commit")
    };
    assert_eq!(ended.to_string(), waited.to_string());
    let report = shukuzo_core::error::report(error);
    assert!(report.contains(&waited.to_string()), "{report}; {waited}");
}

/// redb rolls a poisoned transaction back and stays writable, and so does the store.
#[test]
fn poisoned_commit_rolls_back_and_continues() {
    let directory = shukuzo_test_utils::directory::scratch();
    let store = open(directory.path(), &[spec::small_genesis()]);
    let published = store.core.published.load_full();
    let write = store.core.db.begin_write().unwrap();
    {
        let mut aux = write.open_table(blockchain::AUX).unwrap();
        let _ = aux.insert(b"poisoned".as_slice(), b"value".as_slice()).unwrap();
        #[expect(
            clippy::disallowed_methods,
            reason = "the test proves a transaction poisoned by a panic rolls back"
        )]
        let panicked = std::panic::catch_unwind(core::panic::AssertUnwindSafe(|| {
            aux.retain(|_, _| panic!("poison the transaction"))
        }));
        assert_eq!(panicked.unwrap_err().downcast_ref::<&str>(), Some(&"poison the transaction"));
    }
    assert!(store.commit_unfinalized(write).is_err());
    assert!(Arc::ptr_eq(&published, &store.core.published.load_full()));
    assert!(store.ended().is_none());
    let _ = store.state().unwrap();
    let continued_write = store.core.db.begin_write().unwrap();
    let _ = continued_write
        .open_table(blockchain::AUX)
        .unwrap()
        .insert(b"continued".as_slice(), b"value".as_slice())
        .unwrap();
    store.commit_unfinalized(continued_write).unwrap();
    let read = store.core.db.begin_read().unwrap();
    let aux = read.open_table(blockchain::AUX).unwrap();
    assert!(aux.get(b"poisoned".as_slice()).unwrap().is_none());
    assert!(aux.get(b"continued".as_slice()).unwrap().is_some());
}

/// The store keeps no concluded GRANDPA round: a write leaves it out, and an open removes those an
/// earlier version kept and returns their room.
#[test]
fn concluded_grandpa_rounds_are_not_kept() {
    let directory = shukuzo_test_utils::directory::scratch();
    let store = open(directory.path(), &[spec::small_genesis()]);
    let rounds = [7_u64, 8]
        .map(|number| [finality::record::GRANDPA_CONCLUDED_ROUNDS, &number.to_le_bytes()].concat());
    let voter = finality::record::GRANDPA_VOTER_ROUNDS;
    let concluded = [(rounds[0].as_slice(), b"votes".as_slice()), (voter, b"voter".as_slice())];
    store.insert_aux(&concluded, &[]).unwrap();
    assert_eq!(store.get_aux(&rounds[0]).unwrap(), None);
    let votes = vec![1; 8 << 20_u32];
    let write = store.core.db.begin_write().unwrap();
    let mut aux = write.open_table(blockchain::AUX).unwrap();
    for round in &rounds {
        let _ = aux.insert(round.as_slice(), votes.as_slice()).unwrap();
    }
    drop(aux);
    store.commit_unfinalized(write).unwrap();
    drop(store);
    let path = database(directory.path());
    let held = fs::metadata(&path).unwrap().len();
    let reopened = open(directory.path(), &[spec::small_genesis()]);
    assert_eq!(rounds.map(|round| reopened.get_aux(&round).unwrap()), [None, None]);
    assert_eq!(reopened.get_aux(voter).unwrap().as_deref(), Some(b"voter".as_slice()));
    let kept = fs::metadata(&path).unwrap().len();
    assert!(kept + (16 << 20_u32) <= held, "{kept} of {held} bytes");
}

/// Only a voter's round state must reach the disk before its write returns.
#[test]
fn voter_state_is_flushed_only_where_the_node_votes() {
    let directory = shukuzo_test_utils::directory::scratch();
    let store = open(directory.path(), &[spec::small_genesis()]);
    let rounds = [(finality::record::GRANDPA_VOTER_ROUNDS, b"round".as_slice())];
    let unflushed = || store.core.unflushed.load(Ordering::SeqCst);
    store.insert_aux(&rounds, &[]).unwrap();
    assert!(!unflushed());
    store.follow_finality();
    store.insert_aux(&rounds, &[]).unwrap();
    assert!(unflushed());
}

/// A commit whose publication cannot be read does not happen: the store and its database stay at
/// the last publication, so the store never goes on behind its disk.
#[test]
fn unreadable_code_history_refuses_the_commit_it_would_publish() {
    let directory = shukuzo_test_utils::directory::scratch();
    let store = Signed::new().open(directory.path(), None);
    assert!(store.core.published.load().published.committed.is_some());
    let replaced = store.core.db.begin_write().unwrap();
    let name = code::history::IDENTITIES.name().to_owned();
    let _recorded = replaced.delete_table(code::history::IDENTITIES).unwrap();
    let _ = replaced.open_table(TableDefinition::<u64, u64>::new(&name)).unwrap();
    replaced.commit().unwrap();
    let published = store.core.published.load_full();
    let write = store.core.db.begin_write().unwrap();
    let _ = write
        .open_table(blockchain::AUX)
        .unwrap()
        .insert(b"refused".as_slice(), b"value".as_slice())
        .unwrap();
    let refused = store.commit_unfinalized(write).unwrap_err();
    assert!(
        matches!(&refused, StoreError::AccessDatabase(error)
            if matches!(error.as_ref(), redb::Error::TableTypeMismatch { table: _, key: _, value: _ })),
        "{refused:?}"
    );
    assert!(Arc::ptr_eq(&published, &store.core.published.load_full()));
    assert!(store.ended().is_none());
    let read = store.core.db.begin_read().unwrap();
    let aux = read.open_table(blockchain::AUX).unwrap();
    assert!(aux.get(b"refused".as_slice()).unwrap().is_none(), "the commit landed unpublished");
}

/// The revision of the current publication, checked against the one its transaction reads.
fn paired_revision(store: &Store) -> u64 {
    let published = store.core.published.load_full();
    let revision =
        published.read.open_table(CATALOGUE_REVISION).unwrap().get(()).unwrap().unwrap().value();
    assert_eq!(revision, published.published.revision);
    published.published.revision
}

/// Each publication reads exactly the commit its catalogue was prepared from.
#[test]
fn publication_transaction_matches_its_catalogue() {
    let directory = shukuzo_test_utils::directory::scratch();
    let signed = Signed::new();
    let store = signed.open(directory.path(), None);
    let opened = paired_revision(&store);
    store.commit_unfinalized(store.core.db.begin_write().unwrap()).unwrap();
    assert_eq!(paired_revision(&store), opened);
    store.commit_flushed(store.core.db.begin_write().unwrap(), store.core.facts()).unwrap();
    assert_eq!(paired_revision(&store), opened);
    let key = (Kind::Chain(file::Chain::Block), 1);
    let row = Record {
        file: File::import(&mut &b"paired catalogue"[..]).unwrap(),
        range: Range::Changes(1..=1),
        crc: 0,
        writes: file::LogicalWrites::default(),
    };
    let write = store.core.db.begin_write().unwrap();
    let mut next = store.core.facts();
    next.insert(&store.core, &key, &row).unwrap();
    let _ = advance(&write, FILES).unwrap().insert(key.clone(), row.clone()).unwrap();
    store.commit_flushed(write, next).unwrap();
    assert_eq!(paired_revision(&store), opened + 1);
    assert_eq!(
        store
            .core
            .published
            .load()
            .read
            .open_table(FILES)
            .unwrap()
            .get(key)
            .unwrap()
            .unwrap()
            .value(),
        row
    );
}

/// Every attempted commit consumes its identifier, and exhaustion refuses the write.
#[test]
fn commit_ids_are_never_reused() {
    let directory = shukuzo_test_utils::directory::scratch();
    let store = open(directory.path(), &[spec::small_genesis()]);
    let first = store.core.published.load().commit;
    let write = store.core.db.begin_write().unwrap();
    {
        let mut aux = write.open_table(blockchain::AUX).unwrap();
        let _ = aux.insert(b"poisoned".as_slice(), b"value".as_slice()).unwrap();
        #[expect(
            clippy::disallowed_methods,
            reason = "the test proves a transaction poisoned by a panic still consumes its commit id"
        )]
        let panicked = std::panic::catch_unwind(core::panic::AssertUnwindSafe(|| {
            aux.retain(|_, _| panic!("poison the transaction"))
        }));
        assert_eq!(panicked.unwrap_err().downcast_ref::<&str>(), Some(&"poison the transaction"));
    }
    assert!(store.commit_unfinalized(write).is_err());
    assert_eq!(store.core.published.load().commit, first);
    store.commit_unfinalized(store.core.db.begin_write().unwrap()).unwrap();
    assert_eq!(store.core.published.load().commit, first + 2);
    // reason: no other thread commits here, and the commit that follows uses the same ordering as the one that reads the counter.
    store.core.commits.store(u64::MAX - 1, Ordering::SeqCst);
    store.commit_unfinalized(store.core.db.begin_write().unwrap()).unwrap();
    assert_eq!(store.core.published.load().commit, u64::MAX);
    let last = store.core.published.load_full();
    let write = store.core.db.begin_write().unwrap();
    let _ = write
        .open_table(blockchain::AUX)
        .unwrap()
        .insert(b"overflow".as_slice(), b"value".as_slice())
        .unwrap();
    assert!(matches!(store.commit_unfinalized(write).unwrap_err(), StoreError::OrdinalOverflow));
    assert!(Arc::ptr_eq(&last, &store.core.published.load_full()));
    assert!(
        store
            .core
            .db
            .begin_read()
            .unwrap()
            .open_table(blockchain::AUX)
            .unwrap()
            .get(b"overflow".as_slice())
            .unwrap()
            .is_none(),
        "an exhausted commit refuses its write"
    );
}

/// Work an open's recovery removes, seeded in the store at `directory`: scratch in `pending` and
/// an unreferenced file, each with its bytes.
fn disposable(directory: &Path) -> [(PathBuf, &'static [u8]); 2] {
    let pending = directory.join("pending");
    fs::create_dir_all(&pending).unwrap();
    let seeded = [
        (pending.join("sentinel"), b"pending bytes".as_slice()),
        (directory.join("a".repeat(64)), b"unreferenced bytes".as_slice()),
    ];
    for (path, bytes) in &seeded {
        fs::write(path, bytes).unwrap();
    }
    seeded
}

/// Whether each of `seeded` still holds its bytes.
fn kept(seeded: &[(PathBuf, &[u8])]) -> bool {
    seeded.iter().all(|(path, bytes)| path.exists() && fs::read(path).unwrap() == *bytes)
}

/// Whether recovery removed each of `seeded`.
fn removed(seeded: &[(PathBuf, &[u8])]) -> bool {
    seeded.iter().all(|(path, _)| !path.exists())
}

/// A refused chain leaves the store's pending files and unreferenced files where they were.
#[test]
fn incompatible_chain_preserves_pending_and_unreferenced_files() {
    let directory = shukuzo_test_utils::directory::scratch();
    let forks = [keyed_genesis()];
    let store = keyed_through(directory.path(), 33);
    drop(store);
    let seeded = disposable(directory.path());
    let mut document: serde_json::Value = serde_json::from_slice(&spec::small(&forks)).unwrap();
    document["shukuzo"]["hardForks"][0]["authorities"][0][1] = serde_json::json!(2);
    let (changed, _) = crate::chain::Request::try_new(
        &serde_json::to_vec(&document).unwrap(),
        &shukuzo_test_support::runtime::executor(),
        core::num::NonZeroU32::new(32),
        None,
    )
    .unwrap();
    let before = stored_tables(directory.path());
    assert!(!before.is_empty(), "the store records closed files");
    let result = Store::open(
        directory.path(),
        changed,
        None,
        Resources {
            hasher: crate::SeedableRandomState::fixed(),
            effects: crate::sync::testing::observed,
            budgets: Budgets::DEFAULT,
        },
        None,
        &crate::testing::RANDOMNESS,
    );
    assert!(matches!(
        result,
        Err(StoreError::ChainSpecMismatch {
            input: crate::ChainInput::HardFork { block: 0 },
            used: _
        })
    ));
    assert!(stored_tables(directory.path()) == before, "a refused open changed the files table");
    assert!(kept(&seeded), "a refused open removed disposable work");
    drop(open(directory.path(), &forks));
    assert!(removed(&seeded), "an accepted open keeps disposable work");
}

/// The pruning row and the metadata rows the store at `directory` recorded.
fn recorded_policy(directory: &Path) -> (Vec<u8>, Vec<(u8, u32)>) {
    let db = Database::open(directory.join("store.redb")).unwrap();
    let read = db.begin_read().unwrap();
    let pruning = Vec::from(read.open_table(PRUNING).unwrap().get(0).unwrap().unwrap().value());
    let table = read.open_table(METADATA).unwrap();
    let mut metadata = Vec::new();
    for row in table.iter().unwrap() {
        let (key, value) = row.unwrap();
        metadata.push((key.value(), value.value()));
    }
    (pruning, metadata)
}

/// Every table an initialized store owns refuses an incompatible layout before a narrower
/// window changes the stored policy or the first-kept bound.
#[test]
fn opening_layout_refusals_preserve_the_recorded_policy() {
    let mut cases = Vec::new();
    {
        let directory = shukuzo_test_utils::directory::scratch();
        let store = Signed::new().open(directory.path(), Some(1000));
        for (file, db) in [("store.redb", &store.core.db), (view::FILE, &store.core.state)] {
            for table in db.begin_read().unwrap().list_tables().unwrap() {
                let name = table.name();
                // reason: these inputs are checked before the requested policy is resolved.
                if file == "store.redb"
                    && [CHAIN.name(), METADATA.name(), PRUNING.name()].contains(&name)
                {
                    continue;
                }
                cases.push((file, Some(String::from(name))));
            }
        }
    }
    cases.sort_unstable_by_key(|(_, table)| {
        table.as_deref() != Some(crate::changes::CHANGES.name())
    });
    cases.push((view::FILE, None));
    for (file, table) in cases {
        let damaged = table.as_deref().unwrap_or("missing state");
        let directory = shukuzo_test_utils::directory::scratch();
        let signed = Signed::new();
        let store = signed.open(directory.path(), Some(1000));
        drop(store);
        if table.is_none() {
            fs::remove_file(directory.path().join(view::FILE)).unwrap();
        } else {
            let damaged_db = Database::open(directory.path().join(file)).unwrap();
            let write = damaged_db.begin_write().unwrap();
            let _ = write.delete_table(TableDefinition::<u8, u8>::new(damaged)).unwrap();
            let _ = write
                .open_table(TableDefinition::<u8, u8>::new(damaged))
                .unwrap()
                .insert(0, 0)
                .unwrap();
            write.commit().unwrap();
        }
        let before = recorded_policy(directory.path());
        let error = Store::open(
            directory.path(),
            signed.chain(),
            Some(Pruning {
                states: core::num::NonZeroU32::new(1),
                blocks: core::num::NonZeroU32::new(1),
            }),
            Resources {
                hasher: crate::SeedableRandomState::fixed(),
                effects: crate::sync::testing::observed,
                budgets: Budgets::DEFAULT,
            },
            None,
            &crate::testing::RANDOMNESS,
        )
        .expect_err("an incompatible store refuses the open");
        if table.is_none() {
            assert!(
                matches!(error, StoreError::MissingEntry { ref name } if name.ends_with(view::FILE)),
                "{error:?}"
            );
        } else {
            assert!(
                matches!(
                    &error,
                    StoreError::AccessDatabase(source)
                        if matches!(**source, redb::Error::TableTypeMismatch { table: _, key: _, value: _ })
                ),
                "{damaged}: {error:?}"
            );
        }
        assert_eq!(
            recorded_policy(directory.path()),
            before,
            "{damaged}: a refused open changed the policy or metadata"
        );
    }
}

/// A requested pruning that differs from the stored block window, and a stored selection of
/// items whatever the request, refuse the open before recovery: the files table is unchanged.
#[test]
fn incompatible_pruning_refuses_before_recovery() {
    let directory = shukuzo_test_utils::directory::scratch();
    let forks = [keyed_genesis()];
    let store = keyed_through(directory.path(), 33);
    drop(store);
    let seeded = disposable(directory.path());
    let before = stored_tables(directory.path());
    assert!(!before.is_empty(), "the store records closed files");
    let error = reopen_refused(
        directory.path(),
        &forks,
        Some(Pruning {
            states: core::num::NonZeroU32::new(7),
            blocks: core::num::NonZeroU32::new(7),
        }),
    );
    assert!(matches!(error, StoreError::PruningMismatch { stored: _ }), "{error:?}");
    assert!(
        stored_tables(directory.path()) == before,
        "recovery mutated the store before refusing"
    );
    assert!(kept(&seeded), "a refused open removed disposable work");
    drop(open(directory.path(), &forks));
    assert!(removed(&seeded), "an accepted open keeps disposable work");
    let seeded = disposable(directory.path());
    // reason: a malformed pruning record is refused before recovery whatever the request.
    let malformed = [1_u8, 0, 0, 0, 0, 0];
    {
        let db = Database::open(directory.path().join("store.redb")).unwrap();
        let write = db.begin_write().unwrap();
        let _ = write.open_table(PRUNING).unwrap().insert(0, malformed.as_slice()).unwrap();
        write.commit().unwrap();
    }
    let malformed_before = stored_tables(directory.path());
    for requested in [None, Some(Pruning::default())] {
        let refused = reopen_refused(directory.path(), &forks, requested);
        assert!(matches!(refused, StoreError::MalformedRecord), "{refused:?}");
        assert_eq!(refused.kind(), crate::ErrorKind::Backend);
        assert_eq!(refused.to_string(), "database record does not decode");
        assert!(
            stored_tables(directory.path()) == malformed_before,
            "recovery mutated the store before refusing"
        );
        assert!(kept(&seeded), "a refused open removed disposable work");
    }
}

/// A files row as bytes: its kind, first block and record.
type FileRow = (Vec<u8>, u32, Vec<u8>);

const STORED: TableDefinition<'_, (Stored<Kind>, u32), Record> = TableDefinition::new("files");
/// The files rows of the store at `directory`, as bytes.
fn stored_tables(directory: &Path) -> Vec<FileRow> {
    let db = Database::open(directory.join("store.redb")).unwrap();
    let read = db.begin_read().unwrap();
    let files_table = read.open_table(STORED).unwrap();
    let mut files = Vec::new();
    for row in files_table.iter().unwrap() {
        let (key, value) = row.unwrap();
        files.push((Vec::from(key.value().0), key.value().1, value.value().encode()));
    }
    files
}

/// The error of opening the store at `directory` with the pruning `requested`, which it
/// refuses.
fn reopen_refused(
    directory: &Path,
    forks: &[sc_consensus_grandpa::AuthoritySetHardFork<shukuzo_core::block::Block>],
    requested: Option<Pruning>,
) -> StoreError {
    Store::open(
        directory,
        chain(forks),
        requested,
        Resources {
            hasher: crate::SeedableRandomState::fixed(),
            effects: crate::sync::testing::observed,
            budgets: Budgets::DEFAULT,
        },
        None,
        &crate::testing::RANDOMNESS,
    )
    .err()
    .unwrap()
}

/// The scheduled change of authorities to `next`, as a header digest item.
fn scheduled_change(next: &sp_consensus_grandpa::AuthorityPair) -> sp_runtime::DigestItem {
    sp_runtime::DigestItem::Consensus(
        sp_consensus_grandpa::GRANDPA_ENGINE_ID,
        sp_consensus_grandpa::ConsensusLog::<u32>::ScheduledChange(
            sp_consensus_grandpa::ScheduledChange {
                next_authorities: vec![(next.public().into(), 1)],
                delay: 0,
            },
        )
        .encode(),
    )
}

/// The chain and the genesis storage that the chain document `document` describes.
fn chain_of(document: &serde_json::Value) -> (crate::chain::Request, sp_storage::Storage) {
    crate::chain::Request::try_new(
        &serde_json::to_vec(document).unwrap(),
        &shukuzo_test_support::runtime::executor(),
        core::num::NonZeroU32::new(32),
        None,
    )
    .unwrap()
}

/// A checkpoint naming another header at a kept height is an incompatible input, refused
/// before recovery: the files table is unchanged.
#[test]
fn contradictory_checkpoint_refuses_before_recovery() {
    let keys = [
        sp_consensus_grandpa::AuthorityPair::from_seed(&generated::SEED),
        sp_consensus_grandpa::AuthorityPair::from_seed(&[11; 32]),
        sp_consensus_grandpa::AuthorityPair::from_seed(&[12; 32]),
    ];
    let mut headers = vec![generated::genesis()];
    while headers.len() <= 3 {
        let parent = headers.last().unwrap();
        let mut header = shukuzo_test_support::history::child(parent, parent.state_root);
        if header.number == 2 {
            header.digest.push(scheduled_change(&keys[1]));
        }
        headers.push(header);
    }
    let document: serde_json::Value =
        serde_json::from_slice(&generated::document(&[(headers[0].hash(), 0)])).unwrap();
    let directory = shukuzo_test_utils::directory::scratch();
    let (chain, storage) = chain_of(&document);
    let store = Store::open(
        directory.path(),
        chain,
        None,
        Resources {
            hasher: crate::SeedableRandomState::fixed(),
            effects: crate::sync::testing::observed,
            budgets: Budgets { cache_bytes: 1 << 20_u32, ..Budgets::DEFAULT },
        },
        None,
        &crate::testing::RANDOMNESS,
    )
    .unwrap();
    let fragment = |number: usize, key: usize, set| WarpSyncFragment {
        header: headers[number].clone(),
        justification: shukuzo_test_support::justification::justification(
            &headers[number],
            slice::from_ref(&keys[key]),
            1,
            set,
        ),
    };
    store.warp(&[fragment(2, 0, 0), fragment(3, 1, 1)]).unwrap();
    let mut operation = store.begin_operation().unwrap();
    let _ = operation.reset_storage(storage, StateVersion::V1).unwrap();
    operation
        .insert_aux([(
            Vec::from(finality::record::GRANDPA_AUTHORITY_SET),
            Some(
                finality::record::Record {
                    current_authorities: vec![(keys[1].public().into(), 1)],
                    set_id: 1,
                    pending_standard_changes: finality::record::ForkTree::default(),
                    pending_forced_changes: Vec::new(),
                    authority_set_changes: Vec::new(),
                }
                .stored(),
            ),
        )])
        .unwrap();
    operation
        .set_block_data(headers[3].clone(), Some(Vec::new()), None, None, NewBlockState::Final)
        .unwrap();
    store.commit_operation(operation).unwrap();
    let closed = store.closed();
    drop(store);
    assert!(closed.wait(core::time::Duration::ZERO));
    let _ = closed.head().unwrap().unwrap();
    let seeded = disposable(directory.path());
    let before = stored_tables(directory.path());
    let mut conflicting = headers[2].clone();
    conflicting.state_root = H256::repeat_byte(91);
    conflicting.digest.push(scheduled_change(&keys[2]));
    let mut changed = document.clone();
    changed["grandpaWarpSyncCheckpoint"] = serde_json::json!({
        "finalizedBlockHeader": format!("0x{}", hex::encode(conflicting.encode())),
        "grandpaAuthoritySet": format!("0x{}", hex::encode((1_u64, vec![(keys[1].public(), 1_u64)]).encode())),
    });
    let error = Store::open(
        directory.path(),
        chain_of(&changed).0,
        None,
        Resources {
            hasher: crate::SeedableRandomState::fixed(),
            effects: crate::sync::testing::observed,
            budgets: Budgets { cache_bytes: 1 << 20_u32, ..Budgets::DEFAULT },
        },
        None,
        &crate::testing::RANDOMNESS,
    )
    .err()
    .unwrap();
    assert_eq!(error.kind(), crate::ErrorKind::Request);
    assert!(
        matches!(error, StoreError::CheckpointMismatch { block } if block == conflicting.number),
        "{error:?}"
    );
    assert_eq!(
        format!("{error}"),
        format!(
            "the warp sync checkpoint at block {} contradicts the stored canonical chain; pass the checkpoint this store was synced with, or sync into a new base path",
            conflicting.number
        )
    );
    assert!(stored_tables(directory.path()) == before, "a refused open changed the files table");
    assert!(kept(&seeded), "a refused open removed disposable work");
    let reopened = Store::open(
        directory.path(),
        chain_of(&document).0,
        None,
        Resources {
            hasher: crate::SeedableRandomState::fixed(),
            effects: crate::sync::testing::observed,
            budgets: Budgets { cache_bytes: 1 << 20_u32, ..Budgets::DEFAULT },
        },
        None,
        &crate::testing::RANDOMNESS,
    )
    .unwrap();
    drop(reopened);
    assert!(removed(&seeded), "an accepted open keeps disposable work");
}

/// A commit at the trusted checkpoint without the checkpoint's justification refuses
/// `MissingJustification` and leaves the head; with a verified one it commits.
#[test]
fn a_commit_at_the_checkpoint_needs_its_justification() {
    let key = sp_consensus_grandpa::AuthorityPair::from_seed(&generated::SEED);
    let genesis = generated::genesis();
    let mut checkpoint = shukuzo_test_support::history::child(&genesis, genesis.state_root);
    checkpoint
        .digest
        .push(scheduled_change(&sp_consensus_grandpa::AuthorityPair::from_seed(&[11; 32])));
    let mut document: serde_json::Value =
        serde_json::from_slice(&generated::document(&[(genesis.hash(), 0)])).unwrap();
    document["grandpaWarpSyncCheckpoint"] = serde_json::json!({
        "finalizedBlockHeader": format!("0x{}", hex::encode(checkpoint.encode())),
        "grandpaAuthoritySet": format!("0x{}", hex::encode((0_u64, vec![(key.public(), 1_u64)]).encode())),
    });
    let directory = shukuzo_test_utils::directory::scratch();
    let (chain, storage) = chain_of(&document);
    let store = open_arc(directory.path(), Arc::new(chain));
    let first = store.authority_set().advance(slice::from_ref(&genesis), None).unwrap().unwrap();
    crate::testing::bootstrap(
        &store,
        storage.top.into_iter().map(|(key, value)| Row {
            child: None,
            key,
            value: StorageBytes { hashed: value.len() >= 33, bytes: value },
        }),
        &first,
    );
    let commit = |finalized: &Finalized| {
        crate::testing::commit(
            &store,
            checkpoint.clone(),
            Vec::new(),
            Vec::new(),
            shukuzo_test_support::history::empty_body(),
            finalized,
        )
    };
    let unjustified = Finalized::retained(&checkpoint, &checkpoint.hash(), None);
    let error = commit(&unjustified).unwrap_err();
    assert!(matches!(error, StoreError::MissingJustification { block: 1 }), "{error:?}");
    assert_eq!(store.head(), Some((0, genesis.hash())));
    let proof = shukuzo_test_support::justification::justification(
        &checkpoint,
        slice::from_ref(&key),
        1,
        0,
    )
    .encode();
    let finalized =
        store.authority_set().advance(slice::from_ref(&checkpoint), Some(&proof)).unwrap().unwrap();
    commit(&finalized).unwrap();
    assert_eq!(store.head(), Some((1, checkpoint.hash())));
}

pub(crate) fn merkle_from_trie(
    db: &MemoryDB<BlakeTwo256>,
    root: &H256,
    entries: &[Vec<u8>],
) -> MerkleValues {
    let trie = TrieDBBuilder::<LayoutV1<BlakeTwo256>>::new(db, root).build();
    let mut rows = Vec::new();
    for key in entries {
        let entry = Entry::of(key).into_owned();
        let mut nodes = TrieDBNodeIterator::new(&trie).unwrap();
        nodes.prefix(key).unwrap();
        let (_, _, node) = nodes.next().unwrap().unwrap();
        let (hashed, value) = if matches!(entry, Key::Short(_)) {
            match node.node() {
                Node::Leaf(_, Value::Inline(value))
                | Node::NibbledBranch(_, _, Some(Value::Inline(value))) => {
                    (false, Vec::from(value))
                }
                Node::Leaf(_, Value::Node(value))
                | Node::NibbledBranch(_, _, Some(Value::Node(value))) => (true, Vec::from(value)),
                Node::Empty
                | Node::Extension(..)
                | Node::Branch(..)
                | Node::NibbledBranch(_, _, None) => {
                    panic!("a short entry's node holds its value")
                }
            }
        } else {
            (false, Vec::from(node.data()))
        };
        rows.push(shukuzo_core::merkle::Row {
            entry,
            value: StorageBytes { hashed, bytes: value },
        });
    }
    MerkleValues::try_new(rows).unwrap()
}

/// Writes the `metadata` rows `initialize` writes, for a database built without a store.
pub(crate) fn metadata(db: &Database) {
    let write = db.begin_write().unwrap();
    {
        let mut metadata = write.open_table(METADATA).unwrap();
        let _ = metadata.insert(OPEN, 0).unwrap();
        let _ = metadata.insert(FIRST_KEPT, 0).unwrap();
    }
    let _ = write.open_table(CATALOGUE_REVISION).unwrap().insert((), 0).unwrap();
    write.commit().unwrap();
}

pub(crate) fn runtime_code() -> Vec<u8> {
    Vec::from(chain(&[spec::small_genesis()]).code().blob())
}

pub(crate) fn entry_key(key: &[u8]) -> Vec<u8> {
    Vec::from(Entry::of(key).bytes())
}

/// Commits `change` to the state database, flushed, and installs a publication reading it, as
/// a close's record installs the range it applied; a test fabricating flat rows, branch rows
/// or live counts names in `change` the last block they describe with `applied`.
pub(crate) fn stated<T>(store: &Store, change: impl FnOnce(&WriteTransaction) -> T) -> T {
    let write = store.core.state.begin_write().unwrap();
    let changed = change(&write);
    crate::sync::commit(write, &store.core.state_writes).unwrap();
    let mut published = store.core.facts();
    published.view = Arc::new(view::View::try_new(&store.core.state).unwrap());
    store.core.install(store.core.opened(published).unwrap());
    changed
}

/// Names `block` as the last block the state database's rows describe.
pub(crate) fn applied(write: &WriteTransaction, block: u32) {
    let _ = write.open_table(view::APPLIED).unwrap().insert((), (block, [0; 32])).unwrap();
}

/// Names the applied block and its hash in a fixture that will reopen.
pub(crate) fn applied_header(write: &WriteTransaction, header: &Header) {
    let _ = write
        .open_table(view::APPLIED)
        .unwrap()
        .insert((), (header.number, header.hash().0))
        .unwrap();
}

/// The store's shared state, for a test that replaces part of it before the store is shared.
pub(crate) fn core_mut(store: &mut Store) -> &mut Arc<Core> {
    &mut store.core
}

pub(crate) fn overlay(store: &Store, merkle: MerkleValues) {
    *store.overlay.write() = GenerationQueue::new(
        Arc::clone(store.progress.committed()),
        store.chain().blocks_per_file(),
    );
    let mut published = store.core.facts();
    published.merkle = merkle.clone();
    published.drained_merkle = merkle;
    published.generations = Arc::default();
    store.core.install(store.core.opened(published).unwrap());
}

/// A State over directly written rows, whose Merkle values supply its root without a header.
pub(crate) fn state(store: &Store) -> Result<BlockTrie, StoreError> {
    let hold = Hold::Work(store.head_lease());
    let mut facts = store.core.facts();
    // reason: directly written rows describe the head, so without a generation it has drained.
    if facts.generations.is_empty()
        && let Some(head) = facts.committed
    {
        let head = crate::block::Key { number: head.number(), hash: head.hash().0 };
        facts.held = HeldBlocks::new(&head, None);
    }
    let published = Arc::new(store.core.opened(facts)?);
    BlockTrie::try_new(
        crate::state::FinalizedView {
            core: Arc::clone(&store.core),
            published: Arc::clone(&published),
            hold: Some(hold),
            at: published
                .published
                .committed
                .map(|head| crate::block::Key { number: head.number(), hash: head.hash().0 }),
            root: published.published.merkle.root(),
            merkle: Some(published.published.merkle.clone()),
            code: None,
        },
        Arc::clone(store.chain()),
        Arc::clone(&store.runtimes),
        None,
        &mut shukuzo_core::memory::Charge::default(),
    )
}

pub(crate) fn budget() -> Arc<shukuzo_core::memory::Budget> {
    Arc::new(shukuzo_core::memory::Budget::try_new(512 << 20_u32).unwrap())
}

/// A store over the test chain with `forks`, keeping all history.
pub(crate) fn open(
    path: &Path,
    forks: &[sc_consensus_grandpa::AuthoritySetHardFork<shukuzo_core::block::Block>],
) -> Arc<Store> {
    open_with_blocks_per_file(path, forks, 32)
}

pub(crate) fn open_with_blocks_per_file(
    path: &Path,
    forks: &[sc_consensus_grandpa::AuthoritySetHardFork<shukuzo_core::block::Block>],
    blocks_per_file: u32,
) -> Arc<Store> {
    open_pruned(path, forks, blocks_per_file, Pruning::default())
}

/// [`open_with_blocks_per_file`] under `pruning`.
pub(crate) fn open_pruned(
    path: &Path,
    forks: &[sc_consensus_grandpa::AuthoritySetHardFork<shukuzo_core::block::Block>],
    blocks_per_file: u32,
    pruning: Pruning,
) -> Arc<Store> {
    crate::testing::open(
        path,
        crate::chain::tests::chain_with_blocks_per_file(forks, blocks_per_file),
        Some(pruning),
        crate::sync::testing::observed,
    )
}

/// A dropped store releases its directory although another descriptor still refers to the
/// lock's open file, as a child process spawned meanwhile does until it executes.
#[test]
fn dropped_store_releases_its_directory() {
    let directory = shukuzo_test_utils::directory::scratch();
    let store = open(directory.path(), &[spec::small_genesis()]);
    let inherited = store.core.shared.lock_guard.try_clone().unwrap();
    drop(store);
    drop(open(directory.path(), &[spec::small_genesis()]));
    drop(inherited);
}

#[test]
#[expect(
    clippy::disallowed_methods,
    reason = "the test owns the threads that race a reader against the operation under test."
)]
fn readers_share_the_files_lock() {
    let directory = shukuzo_test_utils::directory::scratch();
    let store = open(directory.path(), &[spec::small_genesis()]);
    let expected = store.availability(0..=1, 0).unwrap();
    let (first, second) = std::thread::scope(|scope| {
        // reason: the guard lives inside the scope, so a timed-out reader is released by the
        // unwinding guard before the scope joins it.
        let guard = store.core.files.read();
        let (sent, received) = std::sync::mpsc::sync_channel(2);
        for _ in 0..2 {
            let (store, sent) = (&store, sent.clone());
            let _ = scope.spawn(move || sent.send(store.availability(0..=1, 0)).unwrap());
        }
        let first = received.recv_timeout(core::time::Duration::from_secs(5));
        let second = received.recv_timeout(core::time::Duration::from_secs(5));
        drop(guard);
        (first, second)
    });
    assert_eq!(first.unwrap().unwrap(), expected);
    assert_eq!(second.unwrap().unwrap(), expected);
}

#[test]
fn state_owns_snapshot_resources() {
    let (rows, finalized, forks) = bootstrap_rows();
    let directory = shukuzo_test_utils::directory::scratch();
    let store = open(directory.path(), &forks);
    {
        let _import_guard = store.import_lock().write();
        let _ = store.bootstrap(rows.iter().cloned().map(Ok), finalized.header(), None).unwrap();
    }
    let state = store.state().unwrap();
    let owner = Arc::downgrade(&store);
    drop(store);
    assert!(owner.upgrade().is_none());
    rayon::ThreadPoolBuilder::new().num_threads(1).build().unwrap().install(move || {
        assert_eq!(state.merkle().unwrap().root(), finalized.header().state_root);
        for Row { child, key, value: StorageBytes { hashed: _, bytes: value } } in rows {
            let actual = match child {
                Some(child) => state.child_storage(&child, &key).unwrap(),
                None => state.storage(&key).unwrap(),
            };
            assert_eq!(actual, Some(value));
        }
    });
}

/// The flat state bootstrapped from the slice's first block serves every SDK backend read of
/// every key of its three tries as the SDK's in-memory backend over the same pairs, whose root
/// is the first header's state root.
#[test]
fn flat_state_serves_backend() {
    let slice = shukuzo_test_support::slice::slice();
    let (header, proof) = &slice.first;
    let finalized = slice_chain()
        .authority_set()
        .advance(slice::from_ref(header), Some(proof))
        .unwrap()
        .unwrap();
    let threshold = usize::try_from(sp_storage::TRIE_VALUE_NODE_THRESHOLD).unwrap();
    let mut groups = BTreeMap::<Option<ChildInfo>, Vec<_>>::new();
    let mut rows: Vec<Row> = Vec::new();
    for (child, trie) in &slice.state {
        let child = child.as_deref().map(ChildInfo::new_default);
        for (key, value) in trie {
            let hashed = value.len() >= threshold;
            groups
                .entry(child.clone())
                .or_insert(Vec::new())
                .push((key.clone(), Some(value.clone())));
            rows.push(Row {
                child: child.clone(),
                key: key.clone(),
                value: StorageBytes { hashed, bytes: value.clone() },
            });
        }
    }
    let children: Vec<_> = groups.keys().flatten().cloned().collect();
    let mut sdk = sp_state_machine::new_in_mem::<BlakeTwo256>();
    sdk.insert(groups, StateVersion::V1);
    assert_eq!(*sdk.root(), header.state_root);
    let directory = shukuzo_test_utils::directory::scratch();
    let store = crate::testing::open(
        directory.path(),
        slice_chain(),
        Some(Pruning::default()),
        crate::sync::testing::observed,
    );
    let justification = shukuzo_test_support::justification::decode(proof);
    store.warp(&[WarpSyncFragment { header: finalized.header().clone(), justification }]).unwrap();
    let proven = {
        let _import_guard = store.import_lock().write();
        store.bootstrap(rows.iter().cloned().map(Ok), finalized.header(), None).unwrap()
    };
    assert_eq!(proven.blocks().len(), 1);
    assert_eq!(proven.blocks()[0].header(), header);
    assert_eq!(proven.values().root(), header.state_root);
    let root = {
        let state = store.state().unwrap();
        state
            .flat()
            .node(None, &header.state_root, &hash_db::EMPTY_PREFIX)
            .unwrap()
            .expect("the authenticated root node is derivable")
    };
    assert_eq!(<BlakeTwo256 as sp_runtime::traits::Hash>::hash(&root), header.state_root);
    drop(root);
    let row_count = rows.len();
    drop(rows);

    let state = store.state().unwrap();
    let mut expected = sdk.pairs(IterArgs::default()).unwrap();
    let mut top = 0;
    for row in state.flat().owned_rows(None, &(Bound::Unbounded, Bound::Unbounded)).unwrap() {
        let row = row.unwrap();
        let (key, StorageBytes { hashed, bytes: value }) = {
            let (key, value) = &row;
            (key.as_slice(), value.as_slice())
        };
        assert_eq!(expected.next().unwrap().unwrap(), (Vec::from(key), Vec::from(value)));
        assert_eq!(hashed, value.len() >= threshold);
        assert_eq!(state.storage(key).unwrap(), sdk.storage(key).unwrap());
        assert_eq!(state.storage_hash(key).unwrap(), sdk.storage_hash(key).unwrap());
        assert_eq!(state.exists_storage(key).unwrap(), sdk.exists_storage(key).unwrap());
        assert_eq!(state.next_storage_key(key).unwrap(), sdk.next_storage_key(key).unwrap());
        top += 1;
    }
    assert!(expected.next().is_none());
    drop(expected);
    assert_eq!(top, slice.state[&None].len());
    let mut child_rows = 0;
    for child in &children {
        let mut args = IterArgs::default();
        args.child_info = Some(child.clone());
        let mut child_expected = sdk.pairs(args).unwrap();
        for row in
            state.flat().owned_rows(Some(child), &(Bound::Unbounded, Bound::Unbounded)).unwrap()
        {
            let row = row.unwrap();
            let (key, StorageBytes { hashed: _, bytes: value }) = {
                let (key, value) = &row;
                (key.as_slice(), value.as_slice())
            };
            assert_eq!(child_expected.next().unwrap().unwrap(), (Vec::from(key), Vec::from(value)));
            assert_eq!(
                state.child_storage(child, key).unwrap(),
                sdk.child_storage(child, key).unwrap()
            );
            assert_eq!(
                state.child_storage_hash(child, key).unwrap(),
                sdk.child_storage_hash(child, key).unwrap()
            );
            assert_eq!(
                state.exists_child_storage(child, key).unwrap(),
                sdk.exists_child_storage(child, key).unwrap()
            );
            assert_eq!(
                state.next_child_storage_key(child, key).unwrap(),
                sdk.next_child_storage_key(child, key).unwrap()
            );
            child_rows += 1;
        }
        assert!(child_expected.next().is_none());
        let root_key = child.prefixed_storage_key();
        assert_eq!(
            state.next_storage_key(&root_key).unwrap(),
            sdk.next_storage_key(&root_key).unwrap()
        );
    }
    assert_eq!(top + child_rows, row_count);
    drop(state);
    drop(sdk);
    drop(store);
    let reopened = Store::open(
        directory.path(),
        slice_chain(),
        Some(Pruning::default()),
        Resources {
            hasher: crate::SeedableRandomState::fixed(),
            effects: crate::sync::testing::observed,
            budgets: Budgets { cache_bytes: 4 << 30_u32, ..Budgets::DEFAULT },
        },
        None,
        &crate::testing::RANDOMNESS,
    )
    .unwrap();
    assert!(reopened.core.values.node(&header.state_root).is_none());
    assert_eq!(reopened.state().unwrap().merkle().unwrap().root(), header.state_root);
    let reopened_root = {
        let state = reopened.state().unwrap();
        state
            .flat()
            .node(None, &header.state_root, &hash_db::EMPTY_PREFIX)
            .unwrap()
            .expect("the authenticated root node is derivable")
    };
    assert_eq!(<BlakeTwo256 as sp_runtime::traits::Hash>::hash(&reopened_root), header.state_root);
    drop(reopened_root);
}

/// The chain of the recorded slice.
fn slice_chain() -> crate::chain::Request {
    crate::chain::Request::try_new(
        &shukuzo_test_support::slice::document(),
        &shukuzo_test_support::runtime::executor(),
        core::num::NonZeroU32::new(4096),
        None,
    )
    .unwrap()
    .0
}

/// The hard forks that name each of `headers` as the end of a set, with one authority.
fn forks_at(
    headers: [&Header; 2],
) -> Vec<sc_consensus_grandpa::AuthoritySetHardFork<shukuzo_core::block::Block>> {
    let mut forks = Vec::new();
    for (index, header) in headers.into_iter().enumerate() {
        forks.push(sc_consensus_grandpa::AuthoritySetHardFork::<shukuzo_core::block::Block> {
            set_id: u64::try_from(index).unwrap(),
            block: (header.hash(), header.number),
            authorities: vec![(
                sp_consensus_grandpa::AuthorityId::from(sp_core::ed25519::Public::from_raw(
                    [1; 32],
                )),
                1,
            )],
            last_finalized: None,
        });
    }
    forks
}

#[test]
fn finalization_keeps_head_readers() {
    let blocks_per_file = 32;
    let directory = shukuzo_test_utils::directory::scratch();
    let child_a = ChildInfo::new_default(b"a");
    let ab = ChildInfo::new_default(b"ab");
    let a0 = ChildInfo::new_default(b"a\0");
    let initial_children = [
        (child_a.clone(), Vec::from(b"bc"), Vec::from(b"one")),
        (ab.clone(), Vec::from(b"c"), Vec::from(b"two")),
        (a0.clone(), Vec::new(), Vec::from(b"three")),
    ];
    let mut sdk = sp_state_machine::new_in_mem::<BlakeTwo256>();
    let mut initial = vec![(
        None,
        vec![
            (Vec::from(sp_storage::well_known_keys::CODE), Some(runtime_code())),
            (Vec::from(b"a"), Some(Vec::from(b"old"))),
            (Vec::from(b"b"), Some(Vec::from(b"last"))),
        ],
    )];
    for (child, key, value) in &initial_children {
        initial.push((Some(child.clone()), vec![(key.clone(), Some(value.clone()))]));
    }
    sdk.insert(initial, StateVersion::V0);
    let mut rows = Vec::new();
    for row in sdk.pairs(IterArgs::default()).unwrap() {
        let (key, value) = row.unwrap();
        rows.push(Ok(Row { child: None, key, value: StorageBytes::inline(value) }));
    }
    for (child, key, value) in initial_children {
        rows.push(Ok(Row { child: Some(child), key, value: StorageBytes::inline(value) }));
    }
    let first = Header {
        number: blocks_per_file - 2,
        parent_hash: H256::zero(),
        state_root: *sdk.root(),
        extrinsics_root: <BlakeTwo256 as sp_runtime::traits::Hash>::ordered_trie_root(
            Vec::new(),
            StateVersion::V0,
        ),
        digest: sp_runtime::Digest::default(),
    };
    let changes = vec![(Vec::from(b"a"), Some(Vec::from(b"new")))];
    let child_changes = vec![(Vec::from(b"bc"), Some(Vec::from(b"new")))];
    sdk.insert(
        vec![(None, changes.clone()), (Some(child_a.clone()), child_changes.clone())],
        StateVersion::V1,
    );
    let second = shukuzo_test_support::history::child(&first, *sdk.root());
    let hard_forks = forks_at([&first, &second]);

    let store = open_with_blocks_per_file(directory.path(), &hard_forks, blocks_per_file);
    let mut authority = store.chain().authority_set();
    let finalized = authority.advance(slice::from_ref(&first), None).unwrap().unwrap();
    let _ = {
        let _import_guard = store.import_lock().write();
        store.bootstrap(rows.into_iter(), finalized.header(), None)
    }
    .unwrap();
    {
        let _closing_guard = store.import_lock().upgradable_read();
        store.close().map(|closed| assert_eq!(closed, Some(first.number..=first.number)))
    }
    .unwrap();
    let second_finalized = authority.advance(slice::from_ref(&second), None).unwrap().unwrap();
    let old = store.state().unwrap();
    assert_eq!(old.child_storage(&child_a, b"bc").unwrap(), Some(Vec::from(b"one")));
    assert_eq!(old.child_storage(&ab, b"c").unwrap(), Some(Vec::from(b"two")));
    assert_eq!(old.child_storage(&a0, b"").unwrap(), Some(Vec::from(b"three")));
    assert!(old.next_child_storage_key(&child_a, b"bc").unwrap().is_none());
    assert!(old.next_child_storage_key(&a0, b"").unwrap().is_none());
    assert_eq!(
        old.flat()
            .owned_rows(Some(&child_a), &(Bound::Unbounded, Bound::Unbounded))
            .unwrap()
            .count(),
        1
    );
    assert_eq!(
        old.flat()
            .owned_rows(None, &(Bound::Included(&b"a"[..]), Bound::Excluded(&b"b"[..])))
            .unwrap()
            .count(),
        1
    );
    assert_eq!(
        old.flat()
            .owned_rows(None, &(Bound::Excluded(&b"a"[..]), Bound::Included(&b"b"[..])))
            .unwrap()
            .count(),
        1
    );
    assert_eq!(
        old.flat()
            .owned_rows(None, &(Bound::Included(&b"b"[..]), Bound::Excluded(&b"a"[..])))
            .unwrap()
            .count(),
        0
    );
    assert_eq!(old.next_storage_key(b"").unwrap(), sdk.next_storage_key(b"").unwrap());
    assert_eq!(
        old.next_storage_key(ab.prefixed_storage_key().as_slice()).unwrap(),
        sdk.next_storage_key(ab.prefixed_storage_key().as_slice()).unwrap()
    );
    assert!(old.storage(b"absent").unwrap().is_none());
    assert!(old.storage_hash(b"absent").unwrap().is_none());
    assert!(!old.exists_storage(b"absent").unwrap());
    assert!(old.child_storage(&child_a, b"absent").unwrap().is_none());
    assert!(old.child_storage_hash(&child_a, b"absent").unwrap().is_none());
    assert!(!old.exists_child_storage(&child_a, b"absent").unwrap());
    let other = store.state().unwrap();
    {
        let _import_guard = store.import_lock().write();
        store.commit(
            Materialized::try_new(
                &store.state().unwrap(),
                crate::Unfinalized::new(
                    second.clone(),
                    changes,
                    vec![(Vec::from(child_a.storage_key()), child_changes)],
                    StateVersion::V1,
                ),
            )
            .unwrap(),
            shukuzo_test_support::history::empty_body(),
            second_finalized.justification(),
        )
    }
    .unwrap();
    assert_eq!(store.head(), Some((second.number, second.hash())));
    {
        let _closing_guard = store.import_lock().upgradable_read();
        assert_eq!(store.close().unwrap(), Some(second.number..=second.number));
        let closing = store.closing.lock();
        assert!(store.drain(&closing, None).unwrap());
    }
    assert_eq!(store.core.published.load().published.drained(), second.number);
    assert_eq!(old.merkle().unwrap().root(), first.state_root);
    assert_eq!(old.storage(b"a").unwrap(), Some(Vec::from(b"old")));
    assert_eq!(old.child_storage(&child_a, b"bc").unwrap(), Some(Vec::from(b"one")));
    assert_eq!(other.merkle().unwrap().root(), first.state_root);
    drop((old, other));
    let new = store.state().unwrap();
    assert_eq!(new.storage(b"a").unwrap(), Some(Vec::from(b"new")));
    assert_eq!(new.child_storage(&child_a, b"bc").unwrap(), Some(Vec::from(b"new")));
    assert_eq!(new.merkle().unwrap().root(), second.state_root);
    assert_eq!(store.head(), Some((second.number, second.hash())));
}

/// A commit is in the database before its publication installs, and the publication waits
/// for every reader of the unfinalized tree. A head read meanwhile names a block whose point
/// the same reader can read.
#[test]
#[expect(
    clippy::disallowed_methods,
    reason = "the test owns the thread whose commit waits for the reader under test."
)]
fn head_names_a_point_of_the_publication_readers_read() {
    let blocks_per_file = 32;
    let directory = shukuzo_test_utils::directory::scratch();
    let mut sdk = sp_state_machine::new_in_mem::<BlakeTwo256>();
    sdk.insert(
        iter::once((
            None,
            vec![
                (Vec::from(sp_storage::well_known_keys::CODE), Some(runtime_code())),
                (Vec::from(b"a"), Some(Vec::from(b"old"))),
            ],
        )),
        StateVersion::V0,
    );
    let mut rows = Vec::new();
    for row in sdk.pairs(IterArgs::default()).unwrap() {
        let (key, value) = row.unwrap();
        rows.push(Ok(Row { child: None, key, value: StorageBytes::inline(value) }));
    }
    let first = Header {
        number: blocks_per_file - 2,
        parent_hash: H256::zero(),
        state_root: *sdk.root(),
        extrinsics_root: <BlakeTwo256 as sp_runtime::traits::Hash>::ordered_trie_root(
            Vec::new(),
            StateVersion::V0,
        ),
        digest: sp_runtime::Digest::default(),
    };
    let changes = vec![(Vec::from(b"a"), Some(Vec::from(b"new")))];
    sdk.insert(vec![(None, changes.clone())], StateVersion::V1);
    let second = shukuzo_test_support::history::child(&first, *sdk.root());
    let hard_forks = forks_at([&first, &second]);
    let store = open_with_blocks_per_file(directory.path(), &hard_forks, blocks_per_file);
    let mut authority = store.chain().authority_set();
    let finalized = authority.advance(slice::from_ref(&first), None).unwrap().unwrap();
    let _ = {
        let _import_guard = store.import_lock().write();
        store.bootstrap(rows.into_iter(), finalized.header(), None)
    }
    .unwrap();
    {
        let _closing_guard = store.import_lock().upgradable_read();
        assert_eq!(store.close().unwrap(), Some(first.number..=first.number));
    }
    let second_finalized = authority.advance(slice::from_ref(&second), None).unwrap().unwrap();
    let reader = store.tree.read();
    std::thread::scope(|scope| {
        let committing = scope.spawn(|| {
            let _import_guard = store.import_lock().write();
            store.commit(
                Materialized::received(
                    &store.state().unwrap(),
                    second.clone(),
                    changes,
                    Vec::new(),
                )
                .unwrap(),
                shukuzo_test_support::history::empty_body(),
                second_finalized.justification(),
            )
        });
        // The commit can end only once the reader releases the tree, so an end before the
        // database names its block is the commit's failure.
        while store.core.head().unwrap() != Some((second.number, second.hash())) {
            assert!(
                !committing.is_finished(),
                "the commit ended unpublished: {:?}",
                committing.join()
            );
            std::thread::yield_now();
        }
        let (head, _) = store.head().unwrap();
        assert_eq!(head, first.number, "the publication still names the first block");
        assert!(
            store.finalized(Some(&sp_runtime::generic::BlockId::Number(head))).unwrap().is_some()
        );
        drop(reader);
        committing.join().unwrap().unwrap();
    });
    let (head, hash) = store.head().unwrap();
    assert_eq!((head, hash), (second.number, second.hash()));
    assert_eq!(
        store.finalized(Some(&sp_runtime::generic::BlockId::Number(head))).unwrap().unwrap().hash(),
        hash
    );
}

#[test]
fn a_code_deletion_refuses_only_the_blocks_it_executes() {
    let (forks, states) = finality::tests::history(4095);
    let directory = shukuzo_test_utils::directory::scratch();
    let store = open(directory.path(), &forks);
    finality::tests::bootstrap(&store, &states, 0);
    finality::tests::append(&store, &states[1..5]);

    // The upgrade folds recorded identities without executing the intervening blocks.
    let write = store.core().db.begin_write().unwrap();
    {
        let mut identities = write.open_table(code::history::IDENTITIES).unwrap();
        identities.retain(|block, _| block == 4072).unwrap();
        let hash = code::history::hash(&runtime_code());
        for (block, identity) in [(4073, None), (4075, Some(hash))] {
            code::history::record::<code::history::CodeHash>(&mut identities, block, identity)
                .unwrap();
        }
    }
    code::declared::fold(&write, &store).unwrap();
    store.commit_flushed(write, store.core().facts()).unwrap();
    let clock = store.read_view().clock().unwrap();
    assert_eq!(clock.at(4073).unwrap(), 4_073_000);
    assert_eq!(
        clock.require(&(4073..=4076)).unwrap_err().to_string(),
        "no runtime code for blocks 4074..=4075"
    );
    assert_eq!(clock.at(4076).unwrap(), 4_076_000);
}

/// A commit of a file range's last block waits until the range before it is closed.
#[test]
fn commit_waits_for_the_range_before_to_close() {
    let (_, template) = finality::tests::history(4095);
    let mut first = template[0].header().clone();
    first.number = 8;
    let per_file = chain(&[spec::small_genesis()]).requested_blocks_per_file().unwrap().get();
    let mut headers = vec![first];
    while headers.last().unwrap().number < 2 * per_file - 1 {
        let parent = headers.last().unwrap();
        headers.push(shukuzo_test_support::history::child(parent, parent.state_root));
    }
    let (forks, states) = finality::tests::signed(&headers);
    let directory = shukuzo_test_utils::directory::scratch();
    let store = finality::tests::open(directory.path(), &forks);
    finality::tests::bootstrap(&store, &states, 0);
    assert_eq!(store.boundary().unwrap(), Some(8..=8));
    assert_eq!(store.close().unwrap(), Some(8..=8));
    let syncs = store.core.writes.slot_syncs.get();
    crate::testing::commit_empty(&store, &states[1]).unwrap();
    assert_eq!(store.read_view().clock().unwrap().at(9).unwrap(), 9000);
    assert_eq!(store.core.writes.slot_syncs.get(), syncs);
    assert_eq!(store.close().unwrap(), Some(9..=9));
    assert!(store.core.writes.slot_syncs.get() > syncs);
    let (last, between) = states[2..].split_last().unwrap();
    for finalized in between {
        crate::testing::commit_empty(&store, finalized).unwrap();
        let closing = store.closing.lock();
        while store.drain(&closing, None).unwrap() {}
    }
    assert_eq!(store.boundary().unwrap(), Some(10..=31));
    std::thread::scope(|scope| {
        let committing = scope.spawn(|| crate::testing::commit_empty(&store, last));
        assert_eq!(store.close().unwrap(), Some(10..=31));
        committing.join().unwrap().unwrap();
    });
    assert_eq!(store.head(), Some((last.header().number, last.hash())));
    assert_eq!(store.close().unwrap(), Some(32..=63));
}

fn bootstrap_rows() -> (
    Vec<Row>,
    Finalized,
    [sc_consensus_grandpa::AuthoritySetHardFork<shukuzo_core::block::Block>; 1],
) {
    let child = ChildInfo::new_default(b"child");
    let mut sdk = sp_state_machine::new_in_mem::<BlakeTwo256>();
    sdk.insert(
        vec![
            (None, vec![(vec![1; 32], Some(vec![7; 16]))]),
            (Some(child.clone()), vec![(Vec::from(b"key"), Some(vec![8; 64]))]),
        ],
        StateVersion::V1,
    );
    let key = child.prefixed_storage_key().into_inner();
    let rows = vec![
        Row { child: None, key: vec![1; 32], value: StorageBytes::inline(vec![7; 16]) },
        Row {
            child: None,
            key: key.clone(),
            value: StorageBytes::inline(sdk.storage(&key).unwrap().unwrap()),
        },
        Row {
            child: Some(child),
            key: Vec::from(b"key"),
            value: StorageBytes::hashed(vec![8; 64]),
        },
    ];
    let header = Header {
        number: 1,
        state_root: *sdk.root(),
        extrinsics_root: H256::zero(),
        parent_hash: H256::zero(),
        digest: sp_runtime::Digest::default(),
    };
    let forks = [spec::fork(0, (header.hash(), header.number))];
    let finalized =
        finality::tests::authority_set(&forks).unwrap().advance(&[header], None).unwrap().unwrap();
    (rows, finalized, forks)
}

/// Lazy inputs and fixed inventories isolate bootstrap's workspace at both sizes.
/// Transaction bookkeeping is measured; the store cache is fixed for every case.
#[test]
fn bootstrap_memory_stays_bounded_as_state_grows() {
    let mut measurements = Vec::new();
    for child in [None, Some(ChildInfo::new_default(b"memory"))] {
        for count in [32_768_u32, 65_536] {
            let (child_rows, peak) = measure_bootstrap(child.as_ref(), count);
            measurements.push((count, child_rows, peak));
        }
    }
    assert!(
        measurements.iter().all(|(_, _, peak)| *peak <= BOOTSTRAP_PEAK_BYTES),
        "{measurements:?}"
    );
}

/// The peak of live bytes that bootstrap may reach.
const BOOTSTRAP_PEAK_BYTES: usize = 16 << 20;

/// The key of row `number` of the memory test's tries.
fn memory_key(number: u32) -> Vec<u8> {
    [vec![1; 32], Vec::from(number.to_be_bytes())].concat()
}

/// The value of row `number` of the memory test's tries.
fn memory_value(number: u32) -> Vec<u8> {
    [Vec::from(number.to_be_bytes()), vec![7; 508]].concat()
}

const CACHE_BYTES: u64 = 1 << 20;
/// Bootstraps a store from `count` main rows, and from as many rows of `child` when it is
/// given, and returns the number of child rows and the peak of live bytes.
fn measure_bootstrap(child: Option<&ChildInfo>, count: u32) -> (u32, usize) {
    let child_root = child.map(|_| {
        LayoutV1::<BlakeTwo256>::trie_root(
            (0..count).map(|number| (memory_key(number), memory_value(number))),
        )
    });
    let root = LayoutV1::<BlakeTwo256>::trie_root(
        (0..count).map(|number| (memory_key(number), memory_value(number))).chain(
            child.zip(child_root).map(|(info, subroot)| {
                (info.prefixed_storage_key().into_inner(), Vec::from(subroot.as_bytes()))
            }),
        ),
    );
    let header = Header {
        number: 1,
        parent_hash: H256::zero(),
        state_root: root,
        extrinsics_root: H256::zero(),
        digest: sp_runtime::Digest::default(),
    };
    let forks = [spec::fork(0, (header.hash(), header.number))];
    let finalized =
        finality::tests::authority_set(&forks).unwrap().advance(&[header], None).unwrap().unwrap();
    let directory = shukuzo_test_utils::directory::scratch();
    let store = Store::open(
        directory.path(),
        crate::chain::tests::chain_with_blocks_per_file(&forks, 32),
        None,
        Resources {
            hasher: crate::SeedableRandomState::fixed(),
            effects: crate::sync::testing::observed,
            budgets: Budgets { cache_bytes: CACHE_BYTES, ..Budgets::DEFAULT },
        },
        None,
        &crate::testing::RANDOMNESS,
    )
    .unwrap();
    let roots = child.zip(child_root).map(|(info, subroot)| {
        Ok(Row {
            child: None,
            key: info.prefixed_storage_key().into_inner(),
            value: StorageBytes::inline(Vec::from(subroot.as_bytes())),
        })
    });
    let children = child.into_iter().flat_map(|info| {
        (0..count).map(move |number| {
            Ok(Row {
                child: Some(info.clone()),
                key: memory_key(number),
                value: StorageBytes::hashed(memory_value(number)),
            })
        })
    });
    let rows = (0..count)
        .map(|number| {
            Ok(Row {
                child: None,
                key: memory_key(number),
                value: StorageBytes::hashed(memory_value(number)),
            })
        })
        .chain(roots)
        .chain(children);
    let ((proven, entries), peak) = crate::tests::allocated(|| {
        let _import_guard = store.import_lock().write();
        let proven = store.bootstrap(rows, finalized.header(), None).unwrap();
        let entries = proven.values().elements().len();
        (proven, entries)
    });
    assert_eq!(proven.values().root(), root);
    assert_eq!(entries, 1 + usize::from(child.is_some()));
    let child_rows = if child.is_some() { count } else { 0 };
    #[expect(
        clippy::print_stderr,
        reason = "the measurement is printed for the person who runs the test"
    )]
    {
        eprintln!(
            "bootstrap main_rows={count} child_rows={child_rows} value_bytes=512 entries={entries} cache_bytes={CACHE_BYTES} peak_live_bytes={peak} ceiling={BOOTSTRAP_PEAK_BYTES}"
        );
    }
    (child_rows, peak)
}

#[test]
fn bootstrap_failure_leaves_no_state() {
    let directory = shukuzo_test_utils::directory::scratch();
    let (rows, finalized, forks) = bootstrap_rows();
    let store = open(directory.path(), &forks);

    let mut wrong_value = rows.clone();
    wrong_value[0].value.bytes[0] ^= 1;
    let value_error = bootstrap_vec(&store, wrong_value, &finalized).err().unwrap();
    assert_eq!(value_error.kind(), crate::ErrorKind::Source);
    assert!(
        matches!(value_error, StoreError::StateRootMismatch { block, found: _ } if block == finalized.header().number),
        "{value_error:?}"
    );
    let mut wrong_flag = rows.clone();
    wrong_flag[0].value.hashed = true;
    let flag_error = bootstrap_vec(&store, wrong_flag, &finalized).err().unwrap();
    assert_eq!(flag_error.kind(), crate::ErrorKind::Source);
    let mut wrong_child = rows.clone();
    wrong_child[2].value.bytes[0] ^= 1;
    let child_error = bootstrap_vec(&store, wrong_child, &finalized).err().unwrap();
    assert_eq!(child_error.kind(), crate::ErrorKind::Source);
    assert_has_wrong_child_root(&child_error);
    let mut without_child = rows.clone();
    let _ = without_child.pop();
    let missing_child_error = bootstrap_vec(&store, without_child, &finalized).err().unwrap();
    assert_eq!(missing_child_error.kind(), crate::ErrorKind::Source);
    assert_has_wrong_child_root(&missing_child_error);
    let without_root = vec![rows[0].clone(), rows[2].clone()];
    let missing_root_error = bootstrap_vec(&store, without_root, &finalized).err().unwrap();
    assert_eq!(missing_root_error.kind(), crate::ErrorKind::Source);
    assert!(matches!(missing_root_error, StoreError::MissingChildRoot), "{missing_root_error:?}");
    let mut interrupted = rows.clone().into_iter().map(Ok).chain(iter::once(Err(
        StoreError::Read(std::io::Error::new(std::io::ErrorKind::Interrupted, "bootstrap source")),
    )));
    let source_error = bootstrap_from(&store, &mut interrupted, &finalized).err().unwrap();
    assert_eq!(source_error.kind(), crate::ErrorKind::Backend);
    assert!(
        matches!(&source_error, StoreError::Read(cause) if cause.kind() == std::io::ErrorKind::Interrupted),
        "{source_error:?}"
    );
    drop(interrupted);
    assert_eq!(store.head(), None);
    assert_eq!(store.core.published.load().published.drained_merkle.elements(), &[]);
    let state_read = store.core.state.begin_read().unwrap();
    assert!(crate::state::flat::tests::facts(&state_read, crate::state::flat::MAIN).0.is_empty());
    assert!(
        crate::state::flat::tests::facts(&state_read, crate::state::flat::CHILDREN).0.is_empty()
    );
    drop(state_read);
    assert_eq!(
        store
            .state()
            .unwrap()
            .flat()
            .owned_rows(None, &(Bound::Unbounded, Bound::Unbounded))
            .unwrap()
            .count(),
        0
    );
    let _ = bootstrap_vec(&store, rows.clone(), &finalized).unwrap();
    assert_eq!(store.head(), Some((finalized.header().number, finalized.hash())));
    let repeated = bootstrap_vec(&store, rows, &finalized).err().unwrap();
    assert_eq!(repeated.kind(), crate::ErrorKind::Request);
    assert!(matches!(repeated, StoreError::UnexpectedState), "{repeated:?}");
}

/// Bootstraps `store` from `rows` under its import lock.
fn bootstrap_from(
    store: &Store,
    rows: &mut dyn Iterator<Item = Result<Row, StoreError>>,
    finalized: &Finalized,
) -> Result<Proven, StoreError> {
    if finalized.header().number > 0
        && let Some(proof) = finalized.justification()
    {
        let justification = shukuzo_test_support::justification::decode(proof);
        store.warp(&[WarpSyncFragment { header: finalized.header().clone(), justification }])?;
    }
    let _import_guard = store.import_lock().write();
    store.bootstrap(rows, finalized.header(), None)
}

/// Bootstraps `store` from the rows `rows`, all of which are readable.
fn bootstrap_vec(
    store: &Store,
    rows: Vec<Row>,
    finalized: &Finalized,
) -> Result<Proven, StoreError> {
    bootstrap_from(store, &mut rows.into_iter().map(Ok), finalized)
}

/// Asserts that `error` says a child has another root than the main state names.
fn assert_has_wrong_child_root(error: &StoreError) {
    assert!(matches!(error, StoreError::ChildRootMismatch), "{error:?}");
}

struct Nodes<'state>(&'state BlockTrie);

impl hash_db::HashDBRef<BlakeTwo256, Vec<u8>> for Nodes<'_> {
    fn get(&self, key: &H256, prefix: hash_db::Prefix<'_>) -> Option<Vec<u8>> {
        self.0.flat().node(None, key, &prefix).unwrap()
    }

    fn contains(&self, key: &H256, prefix: hash_db::Prefix<'_>) -> bool {
        self.get(key, prefix).is_some()
    }
}

#[test]
fn materialize_resolves_by_hash() {
    for bytes in [1, 1 << 20_u32] {
        let directory = shukuzo_test_utils::directory::scratch();
        let store = Store::open(
            directory.path(),
            chain(&[spec::small_genesis()]),
            Some(Pruning::default()),
            Resources {
                hasher: crate::SeedableRandomState::fixed(),
                effects: crate::sync::testing::observed,
                budgets: Budgets { cache_bytes: bytes, ..Budgets::DEFAULT },
            },
            None,
            &crate::testing::RANDOMNESS,
        )
        .unwrap();
        let children = [ChildInfo::new_default(&[1; 32]), ChildInfo::new_default(&[3; 33])];
        let mut expected = MemoryDB::<BlakeTwo256>::default();
        let mut rows = vec![
            RawRow { key: Vec::from(b":code"), value: StorageBytes::hashed(vec![7; 64]) },
            RawRow {
                key: [vec![1; 32], vec![2; 32]].concat(),
                value: StorageBytes::hashed(vec![3; 64]),
            },
            RawRow {
                key: [vec![1; 32], vec![2; 31], vec![3]].concat(),
                value: StorageBytes::inline(vec![8; 8]),
            },
            RawRow { key: vec![4; 40], value: StorageBytes::hashed(vec![5; 64]) },
        ];
        let mut child_roots = Vec::new();
        let (root, merkle) = stated(&store, |write| {
            for (index, child) in children.iter().enumerate() {
                let child_rows = vec![RawRow {
                    key: vec![2; 32],
                    value: StorageBytes::hashed(vec![9 + u8::try_from(index).unwrap(); 64]),
                }];
                let root =
                    shukuzo_core::merkle::testing::rebuild(&mut expected, &child_rows).unwrap();
                child_roots.push(root);
                rows.push(RawRow {
                    key: Vec::from(child.prefixed_storage_key().as_slice()),
                    value: StorageBytes::inline(Vec::from(root.as_bytes())),
                });
                let mut table =
                    crate::state::flat::Trie::open(write, &crate::state::flat::CHILDREN).unwrap();
                for RawRow { key, value: StorageBytes { hashed, bytes: value } } in child_rows {
                    crate::state::flat::tests::set(
                        &mut table,
                        &(child.prefixed_storage_key().as_slice(), key.as_slice()),
                        Some(StorageBytes { hashed, bytes: value.as_slice() }),
                        crate::state::flat::History::at(0),
                    );
                }
            }
            rows.sort_unstable_by(|left, right| left.key.cmp(&right.key));
            let root = shukuzo_core::merkle::testing::rebuild(&mut expected, &rows).unwrap();
            let merkle = {
                let mut table =
                    crate::state::flat::Trie::open(write, &crate::state::flat::MAIN).unwrap();
                for RawRow { key, value: StorageBytes { hashed, bytes: value } } in &rows {
                    crate::state::flat::tests::set(
                        &mut table,
                        &key.as_slice(),
                        Some(StorageBytes { hashed: *hashed, bytes: value.as_slice() }),
                        crate::state::flat::History::at(0),
                    );
                }
                let (merkle, _) = crate::state::tests::merkle(&table).unwrap();
                assert_eq!(merkle.root(), root);
                merkle
            };
            (root, merkle)
        });
        let write = store.core.db.begin_write().unwrap();
        let _ = write.open_table(RESUME).unwrap().insert(0, (0, [0; 32])).unwrap();
        let mut facts = store.core.facts();
        facts.drained_merkle = merkle.clone();
        store.commit_flushed(write, facts).unwrap();
        overlay(&store, merkle);

        for RawRow { key, value: StorageBytes { hashed: _, bytes: value } } in &rows {
            store.core.values.clear();
            let state = state(&store).unwrap();
            let nodes = Nodes(&state);
            assert_eq!(
                sp_trie::read_trie_value::<LayoutV1<BlakeTwo256>, _>(
                    &nodes, &root, key, None, None
                )
                .unwrap(),
                Some(value.clone())
            );
        }
        // reason: one root was pushed for each of the children above.
        for (child, child_root) in children.iter().zip(child_roots) {
            store.core.values.clear();
            let state = state(&store).unwrap();
            let nodes = Nodes(&state);
            assert_eq!(
                sp_trie::read_child_trie_value::<LayoutV1<BlakeTwo256>, _>(
                    child.keyspace(),
                    &nodes,
                    &child_root,
                    &[2; 32],
                    None,
                    None
                )
                .unwrap(),
                state.child_storage(child, &[2; 32]).unwrap()
            );
        }
        store.core.values.clear();
        let state = state(&store).unwrap();
        assert_eq!(
            state.flat().node(None, &root, &hash_db::EMPTY_PREFIX).unwrap(),
            expected.get(&root, hash_db::EMPTY_PREFIX)
        );
        assert!(
            state
                .flat()
                .node(None, &H256::repeat_byte(255), &(&[1; 64], Some(2)))
                .unwrap()
                .is_none()
        );
    }
}

fn write_rows(store: &Store, rows: &[Row]) -> MerkleValues {
    let merkle = stated(store, |write| {
        let mut state = crate::state::flat::Trie::open(write, &crate::state::flat::MAIN).unwrap();
        let mut children =
            crate::state::flat::Trie::open(write, &crate::state::flat::CHILDREN).unwrap();
        for Row { child, key, value: StorageBytes { hashed, bytes: value } } in rows {
            if let Some(child) = child {
                crate::state::flat::tests::set(
                    &mut children,
                    &(child.prefixed_storage_key().as_slice(), key.as_slice()),
                    Some(StorageBytes { hashed: *hashed, bytes: value.as_slice() }),
                    crate::state::flat::History::at(0),
                );
            } else {
                crate::state::flat::tests::set(
                    &mut state,
                    &key.as_slice(),
                    Some(StorageBytes { hashed: *hashed, bytes: value.as_slice() }),
                    crate::state::flat::History::at(0),
                );
            }
        }
        let (merkle, _) = crate::state::tests::merkle(&state).unwrap();
        merkle
    });
    let write = store.core.db.begin_write().unwrap();
    let _ = write.open_table(RESUME).unwrap().insert(0, (0, [0; 32])).unwrap();
    let mut facts = store.core.facts();
    facts.drained_merkle = merkle.clone();
    store.commit_flushed(write, facts).unwrap();
    overlay(store, merkle.clone());
    merkle
}

#[test]
fn root_error_names_entry() {
    let missing = H256::repeat_byte(42);
    for neighbour in [false, true] {
        let directory = shukuzo_test_utils::directory::scratch();
        let keys = [0x10, 0x11, 0xF0].map(|byte| [vec![byte; 32], vec![0]].concat());
        let rows: Vec<_> = keys
            .iter()
            .map(|key| Row {
                child: None,
                key: key.clone(),
                value: StorageBytes::inline(vec![7; 64]),
            })
            .collect();
        let mut sdk = sp_state_machine::new_in_mem::<BlakeTwo256>();
        sdk.insert(
            [(
                None,
                rows.iter().map(|row| (row.key.clone(), Some(row.value.bytes.clone()))).collect(),
            )],
            StateVersion::V0,
        );
        let header = Header {
            number: 1,
            parent_hash: H256::zero(),
            state_root: *sdk.root(),
            extrinsics_root: <BlakeTwo256 as sp_runtime::traits::Hash>::ordered_trie_root(
                Vec::new(),
                StateVersion::V0,
            ),
            digest: sp_runtime::Digest::default(),
        };
        let forks = [spec::fork(0, (header.hash(), header.number))];
        let store = open(directory.path(), &forks);
        let finalized =
            store.chain().authority_set().advance(slice::from_ref(&header), None).unwrap().unwrap();
        {
            let _import_guard = store.import_lock().write();
            let _ = store.bootstrap(rows.into_iter().map(Ok), finalized.header(), None).unwrap();
        }
        let expected = store.state().unwrap().merkle().unwrap().clone();
        let state = store.state().unwrap();
        assert_eq!(state.merkle().unwrap(), &expected);
        assert_eq!(state.storage(&keys[0]).unwrap(), Some(vec![7; 64]));
        drop(state);
        drop(store);
        {
            let database = Database::open(directory.path().join("state.redb")).unwrap();
            let write = database.begin_write().unwrap();
            crate::state::flat::tests::insert(
                &write,
                crate::state::flat::MAIN,
                keys[usize::from(neighbour)].as_slice(),
                Some(StorageBytes::inline(missing.as_bytes())),
                1,
            );
            write.commit().unwrap();
        }
        let error = Store::open(
            directory.path(),
            chain(&forks),
            Some(Pruning::default()),
            Resources {
                hasher: crate::SeedableRandomState::fixed(),
                effects: crate::sync::testing::observed,
                budgets: Budgets::DEFAULT,
            },
            None,
            &crate::testing::RANDOMNESS,
        )
        .expect_err("altered head rows refuse startup");
        assert_eq!(error.kind(), crate::ErrorKind::Backend);
        assert!(
            matches!(error, StoreError::RebuiltRootMismatch { block: 1, roots: _ }),
            "{error:?}"
        );
    }

    let directory = shukuzo_test_utils::directory::scratch();
    let store = open(directory.path(), &[spec::small_genesis()]);
    let child = ChildInfo::new_default(b"missing");
    let key = child.prefixed_storage_key();
    let _ = write_rows(
        &store,
        &[Row {
            child: None,
            key: Vec::from(key.as_slice()),
            value: StorageBytes::inline(Vec::from(missing.as_bytes())),
        }],
    );
    let state = state(&store).unwrap();
    #[expect(
        clippy::disallowed_methods,
        reason = "the test proves a missing child node surfaces as the panic of the SDK's root computation"
    )]
    let trap = std::panic::catch_unwind(core::panic::AssertUnwindSafe(|| {
        state
            .child_storage_root(
                &child,
                iter::once((b"key".as_slice(), Some(b"value".as_slice()))),
                StateVersion::V1,
            )
            .0
    }))
    .expect_err("missing child node returned a root");
    assert_eq!(
        trap.downcast_ref::<String>().unwrap(),
        &format!(
            "child_storage_root: update entry {:?}: merkle values do not verify: trie traversal failed",
            key.as_slice()
        )
    );
}

/// A state over the current publication of `store`, whose root is `root`.
fn capture_state(store: &Store, root: H256) -> BlockTrie {
    let published = store.core.published.load_full();
    BlockTrie::try_new(
        crate::state::FinalizedView {
            core: Arc::clone(&store.core),
            published: Arc::clone(&published),
            hold: None,
            at: published
                .published
                .committed
                .map(|head| crate::block::Key { number: head.number(), hash: head.hash().0 }),
            root,
            merkle: Some(published.published.merkle.clone()),
            code: None,
        },
        Arc::clone(&store.chain),
        Arc::clone(&store.runtimes),
        None,
        &mut shukuzo_core::memory::Charge::default(),
    )
    .unwrap()
}

#[test]
fn storage_root_matches_delta_trie_root() {
    let first = [vec![0x10; 32], vec![1]].concat();
    let second = [vec![0x10; 32], vec![2]].concat();
    let third = [vec![0x11; 32], vec![1]].concat();
    let mut neighbor = first.clone();
    neighbor[31] = 0x11;
    let child = ChildInfo::new_default(&[0x10; 32]);
    let child_rows = vec![
        RawRow { key: Vec::from(b"a"), value: StorageBytes::hashed(vec![5; 64]) },
        RawRow { key: Vec::from(b"b"), value: StorageBytes::inline(vec![6; 64]) },
    ];
    let mut expected = MemoryDB::<BlakeTwo256>::default();
    let child_root = shukuzo_core::merkle::testing::rebuild(&mut expected, &child_rows).unwrap();
    let mut top = vec![
        RawRow { key: Vec::from(b":code"), value: StorageBytes::inline(vec![1; 64]) },
        RawRow { key: first.clone(), value: StorageBytes::hashed(vec![2; 64]) },
        RawRow { key: second.clone(), value: StorageBytes::inline(vec![3; 64]) },
        RawRow { key: third.clone(), value: StorageBytes::inline(vec![4; 8]) },
        RawRow {
            key: Vec::from(child.prefixed_storage_key().as_slice()),
            value: StorageBytes::inline(Vec::from(child_root.as_bytes())),
        },
    ];
    top.sort_unstable_by(|left, right| left.key.cmp(&right.key));
    let root = shukuzo_core::merkle::testing::rebuild(&mut expected, &top).unwrap();
    let rows: Vec<_> = top
        .iter()
        .map(|RawRow { key, value: StorageBytes { hashed, bytes: value } }| Row {
            child: None,
            key: key.clone(),
            value: StorageBytes { hashed: *hashed, bytes: value.clone() },
        })
        .chain(child_rows.iter().map(
            |RawRow { key, value: StorageBytes { hashed, bytes: value } }| Row {
                child: Some(child.clone()),
                key: key.clone(),
                value: StorageBytes { hashed: *hashed, bytes: value.clone() },
            },
        ))
        .collect();
    for bytes in [1, 1 << 20_u32] {
        let directory = shukuzo_test_utils::directory::scratch();
        let store = Store::open(
            directory.path(),
            chain(&[spec::small_genesis()]),
            Some(Pruning::default()),
            Resources {
                hasher: crate::SeedableRandomState::fixed(),
                effects: crate::sync::testing::observed,
                budgets: Budgets { cache_bytes: bytes, ..Budgets::DEFAULT },
            },
            None,
            &crate::testing::RANDOMNESS,
        )
        .unwrap();
        assert_eq!(write_rows(&store, &rows).root(), root);

        for version in [StateVersion::V0, StateVersion::V1] {
            let deltas = [
                Vec::new(),
                vec![(neighbor.clone(), Some(vec![7; 64]))],
                vec![(first.clone(), None), (second.clone(), None)],
                vec![(third.clone(), None), (neighbor.clone(), Some(vec![8; 64]))],
                vec![(Vec::from(b":code"), Some(vec![9; 64]))],
                vec![(Vec::from(b":code"), None)],
                vec![(Vec::from(b":new"), Some(vec![10; 64]))],
                vec![(first.clone(), None), (first.clone(), Some(vec![11; 64]))],
                top.iter().map(|row| (row.key.clone(), None)).collect(),
                // Short keys that are byte prefixes of other entries' keys.
                vec![
                    (Vec::from(b":cod"), Some(vec![12; 64])),
                    (Vec::new(), Some(vec![13; 4])),
                    (vec![0x10; 16], Some(vec![14; 4])),
                    ([b":code".as_slice(), &[1; 32]].concat(), Some(vec![15; 4])),
                ],
                vec![(Vec::from(b":code"), None), (vec![0x10; 16], None)],
            ];
            for delta in deltas {
                store.core.values.clear();
                let state = capture_state(&store, root);
                let mut independent = expected.clone();
                let wanted = match version {
                    StateVersion::V0 => {
                        sp_trie::delta_trie_root::<LayoutV0<BlakeTwo256>, _, _, _, _, _>(
                            &mut independent,
                            root,
                            delta.clone(),
                            None,
                            None,
                        )
                    }
                    StateVersion::V1 => {
                        sp_trie::delta_trie_root::<LayoutV1<BlakeTwo256>, _, _, _, _, _>(
                            &mut independent,
                            root,
                            delta.clone(),
                            None,
                            None,
                        )
                    }
                }
                .unwrap();
                let (actual, transaction) = state.storage_root(
                    delta.iter().map(|(key, value)| (key.as_slice(), value.as_deref())),
                    version,
                );
                assert_eq!(actual, wanted, "version {version:?} delta {delta:?}");
                drop(transaction);
                let (normalized, _) = crate::nodes::update::normalized(delta.clone(), Vec::new());
                let borrowed: Vec<_> = normalized
                    .iter()
                    .map(|(key, value)| (key.as_slice(), value.as_deref()))
                    .collect();
                let (computed_root, transaction, old) = crate::nodes::update::main_root(
                    state.root(),
                    &borrowed,
                    version,
                    &|hash, prefix| state.flat().node(None, hash, &prefix),
                )
                .unwrap();
                let computed = crate::nodes::update::TrieUpdate {
                    root: computed_root,
                    transaction,
                    main: normalized,
                    children: Vec::new(),
                    old: (old, Vec::new()),
                    taken: (Vec::new(), Vec::new()),
                    lost: Vec::new(),
                    head: None,
                    rewritten: false,
                    inserted: Vec::new(),
                };
                let merkle = computed
                    .merkle(version, &|hash, prefix| state.flat().node(None, hash, &prefix))
                    .unwrap();
                let values =
                    crate::state::successor(state.merkle().unwrap(), merkle.clone()).unwrap();
                let mut nodes = computed.transaction;
                assert_eq!(values.materialize(&mut nodes), wanted);
                let overlay = crate::nodes::delta::Delta::over(
                    |hash: &H256, prefix: hash_db::Prefix<'_>| match nodes
                        .raw(hash, prefix)
                        .filter(|(_, count)| *count > 0)
                    {
                        Some((node, _)) => Ok(Some(node.clone())),
                        None => state.flat().node(None, hash, &prefix),
                    },
                    crate::SeedableRandomState::fixed(),
                );
                let mut kept: BTreeMap<_, _> =
                    top.iter().map(|row| (row.key.clone(), row.value.bytes.clone())).collect();
                for (key, value) in &delta {
                    match value {
                        Some(value) => {
                            let _ = kept.insert(key.clone(), value.clone());
                        }
                        None => {
                            let _ = kept.remove(key);
                        }
                    }
                }
                let overlay_db: &dyn hash_db::HashDB<BlakeTwo256, Vec<u8>> = &overlay;
                for (key, value) in kept {
                    assert_eq!(
                        sp_trie::read_trie_value::<LayoutV1<BlakeTwo256>, _>(
                            &overlay_db,
                            &wanted,
                            &key,
                            None,
                            None,
                        )
                        .unwrap(),
                        Some(value),
                        "materialized version {version:?} delta {delta:?}"
                    );
                }
                assert_eq!(state.merkle().unwrap().root(), root);
                assert_eq!(state.storage(b":code").unwrap(), Some(vec![1; 64]));
            }
            for delta in [
                Vec::new(),
                vec![(Vec::from(b"a"), Some(vec![12; 64]))],
                vec![(Vec::from(b"a"), None), (Vec::from(b"b"), None)],
            ] {
                store.core.values.clear();
                let state = capture_state(&store, root);
                let mut independent = expected.clone();
                let wanted = match version {
                    StateVersion::V0 => {
                        sp_trie::child_delta_trie_root::<LayoutV0<BlakeTwo256>, _, _, _, _, _, _>(
                            child.keyspace(),
                            &mut independent,
                            child_root,
                            delta.clone(),
                            None,
                            None,
                        )
                    }
                    StateVersion::V1 => {
                        sp_trie::child_delta_trie_root::<LayoutV1<BlakeTwo256>, _, _, _, _, _, _>(
                            child.keyspace(),
                            &mut independent,
                            child_root,
                            delta.clone(),
                            None,
                            None,
                        )
                    }
                }
                .unwrap();
                let (actual, empty, transaction) = state.child_storage_root(
                    &child,
                    delta.iter().map(|(key, value)| (key.as_slice(), value.as_deref())),
                    version,
                );
                assert_eq!(actual, wanted);
                assert_eq!(empty, actual == shukuzo_core::merkle::EMPTY_TRIE_ROOT);
                drop(transaction);
                let top_delta = [(
                    Vec::from(child.prefixed_storage_key().as_slice()),
                    if empty { None } else { Some(Vec::from(actual.as_bytes())) },
                )];
                let wanted = match version {
                    StateVersion::V0 => {
                        sp_trie::delta_trie_root::<LayoutV0<BlakeTwo256>, _, _, _, _, _>(
                            &mut independent,
                            root,
                            top_delta.clone(),
                            None,
                            None,
                        )
                    }
                    StateVersion::V1 => {
                        sp_trie::delta_trie_root::<LayoutV1<BlakeTwo256>, _, _, _, _, _>(
                            &mut independent,
                            root,
                            top_delta.clone(),
                            None,
                            None,
                        )
                    }
                }
                .unwrap();
                assert_eq!(
                    state
                        .storage_root(
                            top_delta.iter().map(|(key, value)| (key.as_slice(), value.as_deref())),
                            version
                        )
                        .0,
                    wanted
                );
            }
            let state = capture_state(&store, root);
            let absent = ChildInfo::new_default(b"absent");
            let (actual, empty, _) = state.child_storage_root(&absent, iter::empty(), version);
            assert!(empty);
            assert_eq!(actual, shukuzo_core::merkle::EMPTY_TRIE_ROOT);
        }
        assert!(expected.get(&root, hash_db::EMPTY_PREFIX).is_some());
    }
}

#[test]
fn recovery_close_removes_replaced_segments_before_open_returns() {
    let mut chain = Signed::new();
    chain.blocks_per_file = 64;
    chain.headers[0].number = 63;
    let directory = shukuzo_test_utils::directory::scratch();
    let store = chain.open(directory.path(), None);
    store.close_all().unwrap();
    let headers = backend::tests::held_chain(&chain, &store, 64);
    backend::tests::finalize(
        &store,
        &headers.iter().collect::<Vec<_>>(),
        chain.justify(&headers[63]),
        Vec::new(),
    )
    .unwrap();
    drain(&store);
    drain(&store);
    let published = store.core.published.load();
    let sources: BTreeSet<_> = published
        .published
        .catalogue
        .iter()
        .filter(|(_, kept)| {
            matches!(kept.record().range, Range::Segment(_))
                && *kept.record().range.blocks().end() < 128
        })
        .map(|(_, kept)| kept.record().file.name())
        .collect();
    drop(published);
    assert!(sources.len() > 1);
    let images = shukuzo_test_utils::directory::scratch();
    let image = images.path().join("applied");
    let source = directory.path().to_path_buf();
    let copied = image.clone();
    store.inject(Site::Applied, move || {
        shukuzo_test_utils::directory::copy(&source, &copied);
    });
    store.close_all().unwrap();
    assert!(image.exists());
    assert_eq!(view::View::try_new(&store.core.state).unwrap().applied, 127);
    drop(store);
    for name in &sources {
        assert!(image.join(name).exists());
    }
    let reopened = chain.reopen_pruned(&image, Pruning::default());
    assert_eq!(reopened.core.published.load().published.view.applied, 127);
    let reopened_published = reopened.core.published.load();
    let recorded: BTreeSet<_> = reopened_published
        .published
        .catalogue
        .iter()
        .map(|(_, kept)| kept.record().file.name())
        .collect();
    let mut replaced = 0_u32;
    for name in sources {
        if recorded.contains(&name) {
            assert!(image.join(name).exists());
            continue;
        }
        replaced += 1;
        assert!(!image.join(&name).exists(), "replaced segment {name} remains after recovery");
    }
    assert!(replaced > 0, "recovery merged input segments into another file");
}

/// An open whose key index rebuild fails is refused with the rebuild's error, on every open:
/// the rebuild runs beside the rest of the open and its result is joined before any
/// publication holding the drained state is installed, so no store is returned.
#[test]
fn open_refuses_a_kept_segment_its_key_index_rebuild_cannot_read() {
    let chain = Signed::new();
    let directory = shukuzo_test_utils::directory::scratch();
    let store = chain.open(directory.path(), None);
    let headers = backend::tests::held_chain(&chain, &store, 3);
    backend::tests::finalize(
        &store,
        &headers.iter().collect::<Vec<_>>(),
        chain.justify(&headers[2]),
        Vec::new(),
    )
    .unwrap();
    drain(&store);
    let published = store.core.published.load();
    let segment = published
        .published
        .catalogue
        .iter()
        .filter(|((kind, _), kept)| {
            matches!(kind, Kind::Storage(Storage::Changes(Entry::Main(_))))
                && matches!(kept.record().range, Range::Segment(_))
        })
        .map(|(_, kept)| kept.record().file.name())
        .next()
        .expect("a drained main segment");
    drop(published);
    drop(store);
    let path = directory.path().join(segment);
    fs::remove_file(&path).unwrap();
    fs::create_dir_all(&path).unwrap();
    let (Err(first), Err(again)) =
        (open_existing_of(directory.path(), &chain), open_existing_of(directory.path(), &chain))
    else {
        panic!("a store whose segment its key index cannot read opened")
    };
    assert_eq!(format!("{first}"), format!("{again}"));
}

#[test]
fn admission_refuses_a_state_database_from_a_divergent_history() {
    let chains = (*b"AB").map(|value| {
        Signed::bootstrapped(vec![(None, vec![(b"admission-key".to_vec(), Some(vec![value]))])])
    });
    assert_eq!(chains[0].chain().genesis().hash(), chains[1].chain().genesis().hash());
    assert_ne!(chains[0].headers[0].hash(), chains[1].headers[0].hash());
    assert_eq!(chains[0].headers[0].number, chains[1].headers[0].number);
    let independent =
        [(&chains[0], crate::testing::RANDOMNESS), (&chains[1], crate::testing::OTHER_RANDOMNESS)];
    let directories = independent.map(|(chain, randomness)| {
        let directory = shukuzo_test_utils::directory::scratch();
        let store = Store::open(
            directory.path(),
            chain.chain(),
            Some(Pruning::default()),
            Resources {
                hasher: crate::SeedableRandomState::fixed(),
                effects: crate::sync::testing::observed,
                budgets: Budgets::DEFAULT,
            },
            None,
            &randomness,
        )
        .unwrap();
        chain.bootstrap(&store);
        store.close_all().unwrap();
        assert_eq!(store.head(), Some((chain.headers[0].number, chain.headers[0].hash())));
        drop(store);
        directory
    });
    let left = directories[0].path();
    let right = directories[1].path();
    let _ = fs::copy(right.join("state.redb"), left.join("state.redb")).unwrap();
    let pending = left.join("pending");
    fs::create_dir_all(&pending).unwrap();
    let sentinel = pending.join("sentinel");
    fs::write(&sentinel, b"unchanged").unwrap();
    let before = ["store.redb", "state.redb"].map(|name| fs::read(left.join(name)).unwrap());

    let opened = open_existing_of(left, &chains[0]);
    assert!(opened.is_err(), "a different history's state was accepted");
    assert_eq!(fs::read(sentinel).unwrap(), b"unchanged");
    assert!(
        ["store.redb", "state.redb"].map(|name| fs::read(left.join(name)).unwrap()) == before,
        "database contents changed before the refusal"
    );
}

/// A state database carrying the store's own identity but applied on a divergent history is
/// refused by its applied block's hash alone.
#[test]
fn admission_refuses_a_paired_state_database_applied_on_another_history() {
    let chains = (*b"AB").map(|value| {
        Signed::bootstrapped(vec![(None, vec![(b"admission-key".to_vec(), Some(vec![value]))])])
    });
    assert_eq!(chains[0].headers[0].number, chains[1].headers[0].number);
    assert_ne!(chains[0].headers[0].hash(), chains[1].headers[0].hash());
    let directories = chains.each_ref().map(|chain| {
        let directory = shukuzo_test_utils::directory::scratch();
        let store = chain.open(directory.path(), None);
        store.close_all().unwrap();
        drop(store);
        directory
    });
    let left = directories[0].path();
    let _ = fs::copy(directories[1].path().join(view::FILE), left.join(view::FILE)).unwrap();
    let identity = {
        let db = Database::open(left.join("store.redb")).unwrap();
        let read = db.begin_read().unwrap();
        read.open_table(STORE_ID).unwrap().get(()).unwrap().unwrap().value()
    };
    {
        let db = Database::open(left.join(view::FILE)).unwrap();
        let write = db.begin_write().unwrap();
        let _ = write.open_table(STORE_ID).unwrap().insert((), identity).unwrap();
        write.commit().unwrap();
    }
    let before = ["store.redb", view::FILE].map(|name| fs::read(left.join(name)).unwrap());

    assert!(matches!(Store::admit_directory(left, 64 << 20), Err(StoreError::RecordMismatch)));
    assert_eq!(["store.redb", view::FILE].map(|name| fs::read(left.join(name)).unwrap()), before);
}

/// A consensus version without the record it versions is refused at admission.
#[test]
fn admission_refuses_a_consensus_version_without_its_record() {
    let chain = Signed::new();
    for (removed, versioned) in [
        (finality::record::GRANDPA_AUTHORITY_SET, None),
        (finality::record::BABE_EPOCH_CHANGES, Some(finality::record::BABE_EPOCH_CHANGES_VERSION)),
    ] {
        let directory = shukuzo_test_utils::directory::scratch();
        let path = directory.path();
        drop(chain.open(path, None));
        {
            let db = Database::open(path.join("store.redb")).unwrap();
            let write = db.begin_write().unwrap();
            {
                let mut aux = write.open_table(blockchain::AUX).unwrap();
                let _ = aux.remove(removed).unwrap();
                if let Some(key) = versioned {
                    let _ = aux.insert(key, 3_u32.encode().as_slice()).unwrap();
                }
            }
            write.commit().unwrap();
        }
        let before = ["store.redb", view::FILE].map(|name| fs::read(path.join(name)).unwrap());

        assert!(matches!(Store::admit_directory(path, 64 << 20), Err(StoreError::MissingRecord)));
        assert_eq!(
            ["store.redb", view::FILE].map(|name| fs::read(path.join(name)).unwrap()),
            before
        );
    }
}

/// A packed file whose footer names another format is refused before recovery, both when its
/// catalogue checksum still names the original file and when its checksum matches the foreign
/// footer.
#[test]
fn admission_refuses_a_packed_file_by_its_format_alone() {
    for update_crc in [false, true] {
        let chain = Signed::new();
        let directory = shukuzo_test_utils::directory::scratch();
        let store = chain.open(directory.path(), Some(100));
        store.close_all().unwrap();
        let published = store.core.published.load_full();
        let (key, file) = published
            .published
            .catalogue
            .iter()
            .find_map(|((kind, from), kept)| {
                if matches!(kind, Kind::Storage(Storage::Snapshot(_))) {
                    Some(((kind.clone(), *from), kept.record().file))
                } else {
                    None
                }
            })
            .unwrap();
        drop((published, store));
        let path = directory.path().join(file.name());
        let mut future = fs::read(&path).unwrap();
        let at = future.len() - 128;
        future[at..at + 8].copy_from_slice(b"SZPKD999");
        let crc_at = future.len() - 4;
        let crc = crc32c::crc32c(&future[at..crc_at]);
        future[crc_at..].copy_from_slice(&crc.to_le_bytes());
        fs::write(path, future).unwrap();
        if update_crc {
            let db = Database::open(directory.path().join("store.redb")).unwrap();
            let raw = TableDefinition::<
                (Stored<Kind>, u32),
                (File, Stored<Range>, u32, Stored<file::LogicalWrites>),
            >::new("files");
            let encoded = key.0.encode();
            let write = db.begin_write().unwrap();
            {
                let mut table = write.open_table(raw).unwrap();
                let row = table.get((encoded.as_slice(), key.1)).unwrap().unwrap();
                let (named, range, _, counts) = row.value();
                let (range, counts) = (Vec::from(range), Vec::from(counts));
                drop(row);
                let _ = table
                    .insert(
                        (encoded.as_slice(), key.1),
                        (named, range.as_slice(), crc, counts.as_slice()),
                    )
                    .unwrap();
            }
            write.commit().unwrap();
            drop(db);
        }

        assert!(matches!(
            Store::admit_directory(directory.path(), 64 << 20),
            Err(StoreError::MalformedFile { file: refused }) if refused == file
        ));
        refuse_before_recovery(directory.path(), &chain);
    }
}

/// An open reads the footer and binding of a kept file once, which every row naming the file and
/// its first reader use, and refuses by name a file that is longer or shorter than its rows say or
/// has another footer.
#[test]
fn an_open_reads_each_files_declaration_once() {
    let chain = Signed::new();
    let directory = shukuzo_test_utils::directory::scratch();
    let store = chain.open(directory.path(), Some(100));
    store.close_all().unwrap();
    drop(store);
    let store = chain.reopen(directory.path());
    let published = store.core.published.load_full();
    let mut named = BTreeMap::<_, Vec<_>>::new();
    for ((kind, from), kept) in published.published.catalogue.iter() {
        named.entry(kept.record().file.hash()).or_default().push((kind.clone(), *from));
    }
    drop(published);
    let (hash, rows) = named.into_iter().max_by_key(|(_, rows)| rows.len()).unwrap();
    assert!(rows.len() > 1);
    let file = store.pin(&rows[0].0, rows[0].1).unwrap().file();
    assert_eq!(file.hash(), hash);
    let path = directory.path().join(file.name());
    let bytes = fs::read(&path).unwrap();
    let mut foreign = bytes.clone();
    *foreign.last_mut().unwrap() ^= 1;
    fs::write(&path, &foreign).unwrap();
    for (kind, from) in &rows {
        let _ = store.pin(kind, *from).unwrap().into_raw(64 << 20).unwrap();
    }
    drop(store);
    let shorter = &bytes[..bytes.len() - 1];
    for changed in [foreign.as_slice(), shorter, &[bytes.as_slice(), &[0]].concat()] {
        fs::write(&path, changed).unwrap();
        assert!(matches!(
            Store::admit_directory(directory.path(), 64 << 20),
            Err(StoreError::MalformedFile { file: refused }) if refused == file
        ));
    }
    fs::write(&path, &bytes).unwrap();
    drop(chain.reopen(directory.path()));
}

/// A store that lacks the replay markers' table is refused by that table's name before recovery.
#[test]
fn admission_refuses_a_store_without_replay_markers() {
    let chain = Signed::new();
    let directory = shukuzo_test_utils::directory::scratch();
    let store = chain.open(directory.path(), Some(100));
    store.close_all().unwrap();
    drop(store);
    let db = Database::open(directory.path().join("store.redb")).unwrap();
    let write = db.begin_write().unwrap();
    assert!(
        write
            .delete_table(
                TableDefinition::<(Stored<Kind>, u32), [u8; blockchain::HASH_BYTES]>::new(
                    REPLAY_FILES.name()
                )
            )
            .unwrap()
    );
    write.commit().unwrap();
    drop(db);

    let refused = Store::admit_directory(directory.path(), 64 << 20).map(drop);
    assert!(
        matches!(&refused, Err(StoreError::MissingEntry { name }) if name == REPLAY_FILES.name()),
        "{refused:?}"
    );
    assert_eq!(
        refused.unwrap_err().to_string(),
        "the store lacks replay_files, which its format names; keep it and sync into a new base path"
    );
    refuse_before_recovery(directory.path(), &chain);
}

/// A catalogue key with trailing bytes after an index kind is refused before recovery, for a
/// changes or a snapshot index, in the kept catalogue.
#[test]
fn admission_refuses_malformed_index_catalogue_keys() {
    let index = Entry::Index(scale_info::Path {
        segments: vec![String::from("example"), String::from("AccountId")],
    });
    let files = TableDefinition::<
        (Stored<Kind>, u32),
        (File, Stored<Range>, u32, Stored<file::LogicalWrites>),
    >::new("files");
    for storage in [Storage::Changes(index.clone()), Storage::Snapshot(index)] {
        let encoded = storage.encode();
        for suffix in [&[1][..], &[2][..], &[0xFF; 2][..]] {
            let chain = Signed::new();
            let directory = shukuzo_test_utils::directory::scratch();
            let store = chain.open(directory.path(), Some(100));
            store.close_all().unwrap();
            drop(store);
            let db = Database::open(directory.path().join("store.redb")).unwrap();
            let write = db.begin_write().unwrap();
            let (file, range, crc, counts) = {
                let held = write.open_table(files).unwrap();
                let row = held.first().unwrap().unwrap();
                let (file, range, crc, counts) = row.1.value();
                (file, Vec::from(range), crc, Vec::from(counts))
            };
            let kind = [encoded.as_slice(), suffix].concat();
            let _ = write
                .open_table(files)
                .unwrap()
                .insert((kind.as_slice(), 4096), (file, range.as_slice(), crc, counts.as_slice()))
                .unwrap();
            write.commit().unwrap();
            drop(db);

            let refused = Store::admit_directory(directory.path(), 64 << 20).map(drop);
            assert!(
                matches!(refused, Err(StoreError::Decode(_))),
                "{} {storage:?} {suffix:?}: {refused:?}",
                files.name()
            );
            refuse_before_recovery(directory.path(), &chain);
        }
    }
}

/// The catalogue `store` serves, each key with the file and range of its record.
fn served(store: &Store) -> Vec<((Kind, u32), File, Range)> {
    let catalogue = store.core().facts().catalogue;
    let served = catalogue.iter().map(|(key, kept)| (key, kept.record()));
    served.map(|(key, record)| (key.clone(), record.file, record.range.clone())).collect()
}

/// A warped window store's complete start governs readers and continued import.
#[test]
fn the_complete_start_alone_governs_readers_and_continued_import() {
    let code = sp_storage::well_known_keys::CODE;
    let (directory, store, headers, storage) = history::warped_window_with(None, None);
    let path = directory.path();
    let start = &headers[4];
    let hash = start.hash();
    store.close_all().unwrap();
    let catalogue = served(&store);
    assert_ne!(catalogue, Vec::new());
    let ledger = Requests::open(Arc::clone(&store), 1 << 20).unwrap();
    for _ in 0..2 {
        assert!(ledger.reserve(b"peer", 4, hash.as_bytes(), &[]).unwrap());
    }
    drop(ledger);
    let verify = |store: &Store, head: &Header| {
        assert_eq!(store.head(), Some((head.number, head.hash())));
        assert_eq!(store.core.facts().states(head.number), Some(4..=head.number));
        for header in &headers[2..4] {
            assert!(matches!(
                store.state_at(header.hash(), TrieCacheContext::Untrusted),
                Err(sp_blockchain::Error::UnknownBlock(_))
            ));
        }
        let state = store.state_at(head.hash(), TrieCacheContext::Untrusted).unwrap();
        assert_eq!(*state.root(), head.state_root);
        assert_eq!(state.storage(code).unwrap().as_ref(), storage.top.get(code));
    };
    verify(&store, start);
    let chain = Arc::clone(store.chain());
    drop(store);
    assert!(Store::check(path, 64 << 20, crate::sync::testing::observed).unwrap().intact);
    let before = tree(path);
    let read = reader(path, crate::chain::Request::from(Arc::clone(&chain))).unwrap();
    verify(&read, start);
    assert_eq!(served(&read), catalogue);
    drop(read);
    assert!(tree(path) == before, "the reader changed the store");

    let (store, _) = history::warped_store(path);
    verify(&store, start);
    assert_eq!(served(&store), catalogue);
    let ledger = Requests::open(Arc::clone(&store), 1 << 20).unwrap();
    assert_eq!(ledger.count(b"peer", hash.as_bytes(), &[]).unwrap(), 2);
    assert!(!ledger.reserve(b"peer", 4, hash.as_bytes(), &[]).unwrap());
    drop(ledger);
    let next = shukuzo_test_support::history::child(start, start.state_root);
    let mut operation = store.begin_operation().unwrap();
    store.begin_state_operation(&mut operation, hash).unwrap();
    operation.update_storage(Vec::new(), Vec::new()).unwrap();
    operation
        .set_block_data(next.clone(), Some(Vec::new()), None, None, NewBlockState::Final)
        .unwrap();
    store.commit_operation(operation).unwrap();
    verify(&store, &next);
    store.close_all().unwrap();
    let _ = store.prune().unwrap();
    verify(&store, &next);
    let kept = served(&store);
    drop(store);
    assert!(Store::check(path, 64 << 20, crate::sync::testing::observed).unwrap().intact);
    let (store, _) = history::warped_store(path);
    verify(&store, &next);
    assert_eq!(served(&store), kept);
}

fn refuse_before_recovery(path: &Path, chain: &Signed) {
    let pending = path.join("pending");
    fs::create_dir_all(&pending).unwrap();
    let sentinel = pending.join("sentinel");
    fs::write(&sentinel, b"unchanged").unwrap();
    let before = ["store.redb", "state.redb"].map(|name| fs::read(path.join(name)).unwrap());
    let reopened = Store::open(
        path,
        chain.chain(),
        Some(Pruning {
            states: core::num::NonZeroU32::new(80),
            blocks: core::num::NonZeroU32::new(80),
        }),
        Resources {
            hasher: crate::SeedableRandomState::fixed(),
            effects: crate::sync::testing::observed,
            budgets: Budgets::DEFAULT,
        },
        None,
        &crate::testing::RANDOMNESS,
    );
    assert!(reopened.is_err(), "the incompatible store opened");
    assert_eq!(fs::read(&sentinel).ok().as_deref(), Some(b"unchanged".as_slice()));
    assert!(
        ["store.redb", "state.redb"].map(|name| fs::read(path.join(name)).unwrap()) == before,
        "database contents changed before the refusal"
    );
}

/// Moves the file at `named` into `outside` and leaves a link to it at the name, returning the
/// link's target and its bytes.
fn link_outside(named: &Path, outside: &Path) -> (PathBuf, Vec<u8>) {
    let target = outside.join(named.file_name().unwrap());
    let _ = fs::copy(named, &target).unwrap();
    fs::remove_file(named).unwrap();
    std::os::unix::fs::symlink(&target, named).unwrap();
    let bytes = fs::read(&target).unwrap();
    (target, bytes)
}

/// Confirms that the target still contains the test's bytes, then restores the regular name.
fn restore_link(named: &Path, target: &Path, bytes: &[u8]) {
    let mut actual = vec![0; bytes.len()];
    let mut input = fs::File::open(target).unwrap();
    input.read_exact(&mut actual).unwrap();
    assert_eq!(input.read(&mut [0]).unwrap(), 0);
    assert_eq!(actual, bytes);
    fs::remove_file(named).unwrap();
    fs::rename(target, named).unwrap();
}

#[test]
fn a_cold_historical_read_refuses_a_linked_packed_file() {
    let key = [0x43; 33];
    let value = vec![0x37; 64];
    let chain = Signed::bootstrapped(vec![(None, vec![(key.to_vec(), Some(value.clone()))])]);
    let directory = shukuzo_test_utils::directory::scratch();
    let store = chain.open(directory.path(), None);
    store.close_all().unwrap();
    let headers = backend::tests::held_chain(&chain, &store, 3);
    backend::tests::finalize(
        &store,
        &headers.iter().collect::<Vec<_>>(),
        chain.justify(&headers[2]),
        Vec::new(),
    )
    .unwrap();
    drain(&store);
    let entry = Entry::Main(Entry::of(&key).into_owned());
    let published = store.core.published.load_full();
    let file = published
        .published
        .catalogue
        .iter()
        .find(|((kind, _), _)| matches!(kind, Kind::Storage(Storage::Snapshot(found)) if *found == entry))
        .unwrap()
        .1
        .record()
        .file;
    drop((published, store));

    let store = chain.reopen_pruned(directory.path(), Pruning { states: None, blocks: None });
    let named = directory.path().join(file.name());
    let outside = shukuzo_test_utils::directory::scratch();
    let (target, bytes) = link_outside(&named, outside.path());
    let hash = chain.headers[0].hash();
    let refused = store.value(&hash, &key);
    assert!(
        matches!(&refused, Err(StoreError::MistypedEntry { name }) if Path::new(name) == named),
        "{refused:?}"
    );
    restore_link(&named, &target, &bytes);
    assert_eq!(store.value(&hash, &key).unwrap(), Some(value));
}

#[test]
fn admission_refuses_a_linked_packed_file_by_its_open() {
    let chain = Signed::new();
    let directory = shukuzo_test_utils::directory::scratch();
    let store = chain.open(directory.path(), Some(100));
    store.close_all().unwrap();
    let published = store.core.published.load_full();
    let file = published
        .published
        .catalogue
        .iter()
        .find_map(|((kind, _), kept)| {
            if matches!(kind, Kind::Storage(Storage::Snapshot(_))) {
                Some(kept.record().file)
            } else {
                None
            }
        })
        .unwrap();
    drop((published, store));
    let outside = shukuzo_test_utils::directory::scratch();
    let (target, bytes) = link_outside(&directory.path().join(file.name()), outside.path());

    assert!(matches!(
        Store::admit_directory(directory.path(), 64 << 20),
        Err(StoreError::MalformedFile { file: refused }) if refused == file
    ));
    refuse_before_recovery(directory.path(), &chain);
    assert_eq!(fs::read(&target).unwrap(), bytes);
}

/// Admission refuses a linked database name before this open, which refuses one by itself
/// should the name become a link after admission.
#[test]
fn the_writable_database_open_refuses_a_linked_name() {
    let chain = Signed::new();
    let directory = shukuzo_test_utils::directory::scratch();
    let store = chain.open(directory.path(), None);
    store.close_all().unwrap();
    let writes = store.core.writes.database("linked");
    drop(store);
    let outside = shukuzo_test_utils::directory::scratch();
    let named = database(directory.path());
    let (target, bytes) = link_outside(&named, outside.path());

    let refused = existing(named.clone(), &builder(64 << 20), writes).map(drop);
    assert!(
        matches!(&refused, Err(StoreError::MistypedEntry { name }) if Path::new(name) == named),
        "{refused:?}"
    );
    assert_eq!(fs::read(&target).unwrap(), bytes);
}

#[test]
fn admission_refuses_a_fifo_root_without_waiting_for_a_writer() {
    let directory = shukuzo_test_utils::directory::scratch();
    let root = directory.path().join("store");
    shukuzo_test_utils::directory::fifo(&root);
    // reason: the receiver outlives the scope's join, so an admission released after the
    // timeout still delivers its result.
    let (sent, received) = std::sync::mpsc::sync_channel(1);
    let admitted = std::thread::scope(|scope| {
        let _ = scope.spawn(|| {
            let _ = sent.send(Store::admit_directory(&root, 64 << 20).map(drop));
        });
        let admitted = received.recv_timeout(core::time::Duration::from_secs(10));
        // reason: on Linux a FIFO opened for reading and writing waits for no peer and releases
        // an open waiting for one; it stays open until the scope has joined the worker.
        let release = admitted.is_err().then(|| {
            rustix::fs::open(
                &root,
                OFlags::RDWR | OFlags::NONBLOCK | OFlags::CLOEXEC,
                rustix::fs::Mode::empty(),
            )
            .unwrap()
        });
        (admitted, release)
    })
    .0;
    assert!(
        admitted.as_ref().is_ok_and(|admitted| admitted.as_ref().is_err_and(not_a_directory)),
        "{admitted:?}"
    );
}

/// Whether `error` is the kernel's refusal of a name that is no directory.
fn not_a_directory(error: &StoreError) -> bool {
    matches!(error, StoreError::AccessPath { path: _, source } if source.raw_os_error() == Some(rustix::io::Errno::NOTDIR.raw_os_error()))
}

/// A regular file at the store path is no directory: the read-only inspection and an open of an
/// existing store report the kernel's refusal, and only a creating open reports that its
/// creation found the name taken.
#[test]
fn only_a_creating_open_reports_a_file_root_as_taken() {
    let directory = shukuzo_test_utils::directory::scratch();
    let file = directory.path().join("store");
    fs::write(&file, b"not a directory").unwrap();
    let admitted = Store::admit_directory(&file, 64 << 20).map(drop);
    assert!(admitted.as_ref().is_err_and(not_a_directory), "{admitted:?}");
    let to_create = Store::admit_to_create(&file, 64 << 20).map(drop);
    assert!(
        matches!(to_create, Err(StoreError::OccupiedPath { ref path }) if *path == file),
        "{to_create:?}"
    );
    let existing = Store::open_existing(
        &file,
        chain(&[spec::small_genesis()]),
        Resources {
            effects: crate::sync::testing::observed,
            budgets: Budgets::DEFAULT,
            hasher: crate::SeedableRandomState::fixed(),
        },
    )
    .map(drop);
    assert!(existing.as_ref().is_err_and(not_a_directory), "{existing:?}");
    let created = Store::open(
        &file,
        chain(&[spec::small_genesis()]),
        None,
        Resources {
            hasher: crate::SeedableRandomState::fixed(),
            effects: crate::sync::testing::observed,
            budgets: Budgets::DEFAULT,
        },
        None,
        &crate::testing::RANDOMNESS,
    );
    assert!(
        matches!(created, Err(StoreError::OccupiedPath { ref path }) if *path == file),
        "{:?}",
        created.as_ref().err()
    );
    assert_eq!(fs::read(&file).unwrap(), b"not a directory");
}

/// In a directory holding no store, a file at a name the store owns is refused as a mistyped
/// entry before admission looks through it, as in an existing store.
#[test]
fn an_unfinished_root_refuses_an_owned_name_that_is_not_a_directory() {
    let directory = shukuzo_test_utils::directory::scratch();
    let root = directory.path().join("store");
    fs::create_dir(&root).unwrap();
    fs::write(root.join("pending"), b"file").unwrap();
    let refused = Store::admit_directory(&root, 64 << 20).map(drop).unwrap_err();
    let expected = format!("{}", fs::canonicalize(&root).unwrap().join("pending").display());
    assert!(
        matches!(&refused, StoreError::MistypedEntry { name } if *name == expected),
        "{refused:?}"
    );
    assert_eq!(
        format!("{refused}"),
        format!(
            "the store holds {expected} with another type than its format declares; keep it and sync into a new base path"
        )
    );
    assert_eq!(fs::read(root.join("pending")).unwrap(), b"file");
}

/// A dangling link at the main's name beside a published state is reported as that name with
/// another type, not as a missing main.
#[test]
fn admission_reports_a_dangling_main_link_by_its_type() {
    let chain = Signed::new();
    let directory = shukuzo_test_utils::directory::scratch();
    let store = chain.open(directory.path(), Some(100));
    store.close_all().unwrap();
    drop(store);
    let main = directory.path().join("store.redb");
    fs::remove_file(&main).unwrap();
    std::os::unix::fs::symlink(directory.path().join("absent"), &main).unwrap();
    let refused = Store::admit_directory(directory.path(), 64 << 20).map(drop);
    assert!(
        matches!(refused, Err(StoreError::MistypedEntry { ref name }) if name.ends_with("store.redb")),
        "{refused:?}"
    );
}

/// A regular file or a link to a directory in the place of a directory the store owns does not
/// open as that directory: admission and the open refuse it with the kernel's error, remove
/// nothing, and once it is gone the store opens.
#[test]
fn admission_refuses_an_owned_name_that_is_not_a_directory() {
    let chain = Signed::new();
    for name in ["pending", "executions"] {
        for link in [false, true] {
            let directory = shukuzo_test_utils::directory::scratch();
            let store = chain.open(directory.path(), Some(100));
            store.close_all().unwrap();
            drop(store);
            let owned = directory.path().join(name);
            if owned.is_dir() {
                fs::remove_dir_all(&owned).unwrap();
            }
            let outside = shukuzo_test_utils::directory::scratch();
            if link {
                std::os::unix::fs::symlink(outside.path(), &owned).unwrap();
            } else {
                fs::write(&owned, b"obstruction").unwrap();
            }
            let before = tree(directory.path());
            let expected =
                format!("{}", fs::canonicalize(directory.path()).unwrap().join(name).display());
            let refusals = [
                Store::admit_directory(directory.path(), 64 << 20).map(drop),
                open_existing_of(directory.path(), &chain).map(drop),
            ];
            for refused in refusals {
                assert!(
                    matches!(
                        refused,
                        Err(StoreError::MistypedEntry { name: ref found }) if *found == expected
                    ),
                    "{name} {link}: {refused:?}"
                );
            }
            assert!(
                tree(directory.path()) == before,
                "{name} {link}: the refusal changed the store"
            );
            fs::remove_file(&owned).unwrap();
            drop(open_existing_of(directory.path(), &chain).unwrap());
        }
    }
}

/// `directory` and every name under it with its modification time and its bytes, or a link's
/// target, in name order; links are not followed.
pub(crate) fn tree(directory: &Path) -> Vec<(PathBuf, std::time::SystemTime, Vec<u8>)> {
    let modified = fs::symlink_metadata(directory).unwrap().modified().unwrap();
    let mut held = vec![(directory.to_path_buf(), modified, Vec::new())];
    let mut names: Vec<_> =
        fs::read_dir(directory).unwrap().map(|entry| entry.unwrap().path()).collect();
    names.sort_unstable();
    for name in names {
        let metadata = fs::symlink_metadata(&name).unwrap();
        let modified = metadata.modified().unwrap();
        if metadata.is_dir() {
            held.extend(tree(&name));
        } else if metadata.is_symlink() {
            let target = fs::read_link(&name).unwrap().into_os_string().into_encoded_bytes();
            held.push((name, modified, target));
        } else {
            let bytes = fs::read(&name).unwrap();
            held.push((name, modified, bytes));
        }
    }
    held
}

#[test]
fn directory_admission_refuses_incompatible_consensus_versions_before_recovery() {
    let chain = Signed::new();
    for dirty in [false, true] {
        let directory = shukuzo_test_utils::directory::scratch();
        let path = directory.path();
        drop(chain.open(path, None));
        let named = path.join("store.redb");
        {
            let db = Database::open(&named).unwrap();
            let write = db.begin_write().unwrap();
            let _ = write
                .open_table(blockchain::AUX)
                .unwrap()
                .insert(b"grandpa_schema_version".as_slice(), [99, 0, 0, 0].as_slice())
                .unwrap();
            write.commit().unwrap();
        }
        let mut main = fs::read(&named).unwrap();
        if dirty {
            main[9] |= 2;
            fs::write(&named, &main).unwrap();
        }
        let state = fs::read(path.join("state.redb")).unwrap();
        let error = Store::admit_directory(path, 64 << 20).unwrap_err();
        assert!(matches!(
            error,
            StoreError::UnsupportedArtifactVersion {
                artifact: crate::error::VersionedArtifact::GrandpaAux,
                found: Some(99),
                expected: 3
            }
        ));
        assert!(fs::read(&named).unwrap() == main);
        assert!(fs::read(path.join("state.redb")).unwrap() == state);
    }
}

#[test]
fn admission_refuses_an_unsupported_state_version_before_recovery() {
    let chain = Signed::new();
    let directory = shukuzo_test_utils::directory::scratch();
    let store = chain.open(directory.path(), Some(100));
    let write = store.core().state.begin_write().unwrap();
    let _ = write.open_table(VERSION).unwrap().insert((), 99).unwrap();
    write.commit().unwrap();
    drop(store);

    let refused = Store::admit_directory(directory.path(), 64 << 20).map(drop);
    assert!(matches!(
        refused,
        Err(StoreError::UnsupportedVersion { found: Some(99), opens: crate::format::STATE })
    ));
    refuse_before_recovery(directory.path(), &chain);
}

/// A malformed head row is refused at every open. The load reads head rows after the open has
/// written redb's headers, so the files change; a second refusal shows the row was neither
/// repaired nor skipped.
#[test]
fn opens_refuse_malformed_head_rows_with_a_store_error() {
    let key = b"admission-key";
    let chain = Signed::bootstrapped(vec![(None, vec![(key.to_vec(), Some(b"stored".to_vec()))])]);
    let directory = shukuzo_test_utils::directory::scratch();
    drop(chain.open(directory.path(), Some(100)));
    let db = Database::open(directory.path().join("state.redb")).unwrap();
    let write = db.begin_write().unwrap();
    let rows = TableDefinition::<&[u8], Stored<crate::state::flat::Row<'static>>>::new("head");
    // The flag byte has an undefined bit.
    let _ = write
        .open_table(rows)
        .unwrap()
        .insert(key.as_slice(), [4, 29, 0, 0, 0, 0, 255].as_slice())
        .unwrap();
    write.commit().unwrap();
    drop(db);
    for _ in 0..2 {
        let read = open_existing_of(directory.path(), &chain)
            .and_then(|store| store.value(&chain.headers[0].hash(), key).map(drop));
        assert!(matches!(read, Err(StoreError::MalformedRecord)), "{read:?}");
    }
}

enum TableEdit {
    Add,
    Remove,
    Multimap,
    Replace,
}

#[test]
fn admission_refuses_tables_outside_the_declared_layout_before_recovery() {
    let chain = Signed::new();
    for (file, table, edit) in [
        ("store.redb", VERSION.name(), TableEdit::Remove),
        ("store.redb", METADATA.name(), TableEdit::Remove),
        ("store.redb", code::history::IDENTITIES.name(), TableEdit::Remove),
        ("store.redb", <HeapPages as code::history::Family>::TABLE.name(), TableEdit::Remove),
        ("store.redb", crate::runtime::PREPARED.name(), TableEdit::Remove),
        ("store.redb", crate::runtime::RESPONSES.name(), TableEdit::Remove),
        ("store.redb", crate::runtime::DURATIONS.name(), TableEdit::Remove),
        ("store.redb", code::declared::DECLARATIONS.name(), TableEdit::Remove),
        ("store.redb", "finalized_authority_set", TableEdit::Remove),
        ("store.redb", "authority_set_changes", TableEdit::Remove),
        ("store.redb", "blocks", TableEdit::Remove),
        ("store.redb", "aux", TableEdit::Remove),
        (view::FILE, VERSION.name(), TableEdit::Remove),
        (view::FILE, STORE_ID.name(), TableEdit::Remove),
        (view::FILE, counts::LIVE.name(), TableEdit::Remove),
        ("store.redb", "aux", TableEdit::Replace),
        ("store.redb", "unfamiliar", TableEdit::Multimap),
        ("store.redb", "code/0", TableEdit::Multimap),
        (view::FILE, "unfamiliar", TableEdit::Multimap),
        ("store.redb", "unfamiliar", TableEdit::Add),
        ("store.redb", "executed", TableEdit::Add),
        ("store.redb", "pending", TableEdit::Add),
        ("store.redb", "pending/1", TableEdit::Add),
        ("store.redb", "executed_old", TableEdit::Add),
        ("store.redb", "runtimes/99", TableEdit::Add),
        ("store.redb", "code/0", TableEdit::Add),
        ("store.redb", "unfamiliar/1", TableEdit::Add),
        ("store.redb", "branches/1", TableEdit::Add),
        ("store.redb", "code/x", TableEdit::Add),
        ("store.redb", "code/01", TableEdit::Add),
        ("store.redb", "rebuild", TableEdit::Add),
        (view::FILE, "unfamiliar", TableEdit::Add),
        (view::FILE, "executed", TableEdit::Add),
        (view::FILE, "pending", TableEdit::Add),
        (view::FILE, "state_metadata", TableEdit::Add),
    ] {
        let directory = shukuzo_test_utils::directory::scratch();
        let path = directory.path();
        chain.open(path, Some(100)).close_all().unwrap();
        let db = Database::open(path.join(file)).unwrap();
        let write = db.begin_write().unwrap();
        let definition = TableDefinition::<u32, u32>::new(table);
        if matches!(edit, TableEdit::Remove | TableEdit::Replace) {
            assert!(write.delete_table(definition).unwrap(), "{file} {table}");
        }
        match edit {
            TableEdit::Add => {
                let _ = write.open_table(definition).unwrap().insert(1, 1).unwrap();
            }
            TableEdit::Multimap | TableEdit::Replace => {
                let _ = write
                    .open_multimap_table(redb::MultimapTableDefinition::<u32, u32>::new(table))
                    .unwrap()
                    .insert(0, 0)
                    .unwrap();
            }
            TableEdit::Remove => {}
        }
        write.commit().unwrap();
        drop(db);
        let error = Store::admit_directory(path, 64 << 20).map(drop).unwrap_err();
        let name = match (&edit, &error) {
            (TableEdit::Remove, StoreError::MissingEntry { name })
            | (TableEdit::Replace, StoreError::MistypedEntry { name })
            | (TableEdit::Add | TableEdit::Multimap, StoreError::UnexpectedEntry { name }) => name,
            _ => panic!("{file} {table}: {error:?}"),
        };
        assert_eq!(name, table);
        if matches!(edit, TableEdit::Remove) {
            let refused = open_existing_of(path, &chain).unwrap_err();
            assert_eq!(refused.kind(), crate::ErrorKind::Damaged);
            assert!(matches!(&refused, StoreError::MissingEntry { name } if name == table));
            assert_eq!(
                shukuzo_core::error::report(&refused),
                format!(
                    "the store lacks {table}, which its format names; keep it and sync into a new base path"
                )
            );
        }
        refuse_before_recovery(path, &chain);
    }
}

fn declared<K: redb::Key + 'static, V: redb::Value + 'static>(
    names: &mut BTreeSet<String>,
    table: TableDefinition<'_, K, V>,
) -> Result<(), String> {
    if names.insert(String::from(table.name())) {
        Ok(())
    } else {
        Err(format!("{} is declared twice", table.name()))
    }
}

/// Each database's format declares each of its tables once, so the inventory of a database is
/// the set of the names it declares.
#[test]
// plainstyle-allow(test-result): both table macros use `?`, so a unit test would only unwrap a second function holding the same body.
fn each_format_declares_each_table_once() -> Result<(), String> {
    let chain = &mut BTreeSet::new();
    chain_tables!(chain, declared);
    let state = &mut BTreeSet::new();
    state_tables!(state, declared);
    Ok(())
}

/// A replay key with trailing bytes after an index kind is refused before any write.
#[test]
fn admission_refuses_a_malformed_replay_index_key() {
    let index = Storage::Changes(Entry::Index(scale_info::Path {
        segments: vec![String::from("example"), String::from("AccountId")],
    }))
    .encode();
    for version in [0_u8, 1, 2] {
        let chain = Signed::new();
        let directory = shukuzo_test_utils::directory::scratch();
        let path = directory.path();
        drop(chain.open(path, Some(100)));
        let kind = [index.as_slice(), &[version]].concat();
        let db = Database::open(path.join("store.redb")).unwrap();
        let write = db.begin_write().unwrap();
        let _ = write
            .open_table(TableDefinition::<(Stored<Kind>, u32), [u8; blockchain::HASH_BYTES]>::new(
                REPLAY_FILES.name(),
            ))
            .unwrap()
            .insert((kind.as_slice(), 4096), [0; blockchain::HASH_BYTES])
            .unwrap();
        write.commit().unwrap();
        drop(db);

        let databases = ["store.redb", view::FILE];
        let read_database = |name| {
            let mut database = fs::File::open(path.join(name)).unwrap();
            let length = usize::try_from(database.metadata().unwrap().len()).unwrap();
            let mut bytes = vec![0; length];
            std::io::Read::read_exact(&mut database, &mut bytes).unwrap();
            assert_eq!(std::io::Read::read(&mut database, &mut [0]).unwrap(), 0);
            bytes
        };
        let before = databases.map(read_database);
        let reopened = open_existing_of(path, &chain).map(drop);
        let unchanged = databases.map(read_database) == before;
        for refused in [reopened, Store::admit_directory(path, 64 << 20).map(drop)] {
            assert!(
                matches!(refused, Err(StoreError::Decode(_))),
                "version {version}: {refused:?}, databases unchanged: {unchanged}"
            );
        }
        assert!(unchanged, "database contents changed before refusing version {version}");
        refuse_before_recovery(path, &chain);
    }
}

/// Creation evidence is probed without following links, so a link at the intent's name in a
/// store's scratch is scratch the open removes, not an error.
#[test]
fn a_linked_name_in_scratch_is_removed_with_it() {
    let chain = Signed::new();
    let directory = shukuzo_test_utils::directory::scratch();
    drop(chain.open(directory.path(), Some(100)));
    let pending = directory.path().join("pending");
    fs::create_dir_all(&pending).unwrap();
    let intent = pending.join(admission::CREATING);
    std::os::unix::fs::symlink(&intent, &intent).unwrap();
    let kept = core::num::NonZeroU32::new(100);
    drop(chain.reopen_pruned(directory.path(), Pruning { states: kept, blocks: kept }));
    assert!(!pending.exists());
}

/// In an unfinished creation, a directory at the published state's name is that name with
/// another type.
#[test]
fn an_unfinished_root_reports_a_declared_name_of_another_type() {
    let directory = shukuzo_test_utils::directory::scratch();
    let root = directory.path().join("store");
    fs::create_dir(&root).unwrap();
    fs::create_dir(root.join(view::FILE)).unwrap();
    let refused = Store::admit_directory(&root, 64 << 20).map(drop);
    assert!(
        matches!(&refused, Err(StoreError::MistypedEntry { name }) if name.ends_with(view::FILE)),
        "{refused:?}"
    );
}

#[test]
fn admission_refuses_an_unknown_catalogue_range_without_unwinding() {
    for unknown in [false, true] {
        let chain = Signed::new();
        let directory = shukuzo_test_utils::directory::scratch();
        let store = chain.open(directory.path(), Some(100));
        store.close_all().unwrap();
        drop(store);
        let db = Database::open(directory.path().join("store.redb")).unwrap();
        let raw = TableDefinition::<
            (Stored<Kind>, u32),
            (File, Stored<Range>, u32, Stored<file::LogicalWrites>),
        >::new("files");
        let read = db.begin_read().unwrap();
        let table = read.open_table(raw).unwrap();
        let (key, record) = table.first().unwrap().unwrap();
        let (kind, first) = key.value();
        let (file, range, crc, counts) = record.value();
        let mut malformed = range.to_vec();
        if unknown {
            malformed[0] = 99;
        } else {
            malformed.push(0);
        }
        let write = db.begin_write().unwrap();
        let _ = write
            .open_table(raw)
            .unwrap()
            .insert((kind, first), (file, malformed.as_slice(), crc, counts))
            .unwrap();
        write.commit().unwrap();
        drop((key, record));
        drop(table);
        drop(read);
        drop(db);
        refuse_before_recovery(directory.path(), &chain);
    }
}

#[test]
fn admission_refuses_an_unknown_replay_file_kind_without_unwinding() {
    let chain = Signed::new();
    let directory = shukuzo_test_utils::directory::scratch();
    let store = chain.open(directory.path(), Some(100));
    store.close_all().unwrap();
    drop(store);
    let db = Database::open(directory.path().join("store.redb")).unwrap();
    let raw = TableDefinition::<(Stored<Kind>, u32), [u8; blockchain::HASH_BYTES]>::new(
        REPLAY_FILES.name(),
    );
    let write = db.begin_write().unwrap();
    let _ = write.open_table(raw).unwrap().insert(([99_u8].as_slice(), 1), [0; 32]).unwrap();
    write.commit().unwrap();
    drop(db);

    assert!(matches!(
        Store::admit_directory(directory.path(), 64 << 20),
        Err(StoreError::Decode(_))
    ));
    refuse_before_recovery(directory.path(), &chain);
}

/// An admission of an absent path carries its caller's choices for a new store, so a store
/// another creator made there since is refused rather than opened with them.
#[test]
fn an_absent_admission_refuses_the_store_another_creator_made() {
    let chain = Signed::new();
    let directory = shukuzo_test_utils::directory::scratch();
    let path = directory.path().join("store");
    let absent = Store::admit_directory(&path, 64 << 20).unwrap();
    assert!(!absent.exists());
    let created = chain.open(&path, Some(100));
    created.close_all().unwrap();
    let kept = created.pruning().clone();
    drop(created);
    let requested =
        Pruning { states: core::num::NonZeroU32::new(8), blocks: core::num::NonZeroU32::new(8) };

    let opened = absent
        .accept(
            crate::chain::Request::from(chain.chain()),
            pruning::Request::from(&requested),
            Resources {
                hasher: crate::SeedableRandomState::fixed(),
                effects: crate::sync::testing::observed,
                budgets: Budgets::DEFAULT,
            },
            None,
            &crate::testing::RANDOMNESS,
        )
        .and_then(Accepted::open);
    assert!(
        matches!(opened, Err(StoreError::OccupiedPath { path: ref refused }) if *refused == path),
        "{:?}",
        opened.as_ref().err()
    );
    assert_eq!(open_existing_of(&path, &chain).unwrap().pruning(), &kept);

    // A non-store file placed concurrently in the absent path also reports OccupiedPath.
    let stray_dir = directory.path().join("stray");
    let absent = Store::admit_directory(&stray_dir, 64 << 20).unwrap();
    fs::create_dir(&stray_dir).unwrap();
    fs::write(stray_dir.join("other.txt"), b"x").unwrap();
    let opened = absent
        .accept(
            crate::chain::Request::from(chain.chain()),
            pruning::Request::default(),
            Resources {
                hasher: crate::SeedableRandomState::fixed(),
                effects: crate::sync::testing::observed,
                budgets: Budgets::DEFAULT,
            },
            None,
            &crate::testing::RANDOMNESS,
        )
        .and_then(Accepted::open);
    assert!(
        matches!(opened, Err(StoreError::OccupiedPath { path: ref refused }) if *refused == stray_dir),
        "{:?}",
        opened.as_ref().err()
    );
}

/// Opens the store at `path` over `chain` under `pruning` as the node does, running each piece of
/// the open's long work after stating it, and the pieces it stated in order.
pub(crate) fn opened_stating(
    path: &Path,
    chain: impl Into<crate::chain::Request>,
    pruning: &Pruning,
) -> (Arc<Store>, Vec<Settling>) {
    let accepted = Store::admit_directory(path, 64 << 20)
        .unwrap()
        .accept(
            chain.into(),
            pruning::Request::from(pruning),
            Resources {
                hasher: crate::SeedableRandomState::fixed(),
                effects: crate::sync::testing::observed,
                budgets: Budgets::DEFAULT,
            },
            None,
            &crate::testing::RANDOMNESS,
        )
        .unwrap();
    let mut stated = Vec::new();
    let mut opening = accepted.opening().unwrap();
    loop {
        opening = match opening {
            Opening::Ready(store) => return (store, stated),
            Opening::Work(work) => {
                stated.push(work.step());
                work.run().unwrap()
            }
        };
    }
}

/// An open announces loading an existing store and says nothing for one it creates.
#[test]
fn reopen_announces_loading() {
    let chain = Signed::new();
    let directory = shukuzo_test_utils::directory::scratch();
    let path = directory.path().join("store");
    let requested =
        Pruning { states: core::num::NonZeroU32::new(8), blocks: core::num::NonZeroU32::new(8) };
    let (created, stated) = opened_stating(&path, chain.chain(), &requested);
    assert_eq!(stated, Vec::<Settling>::new());
    drop(created);
    let (_reopened, stated) = opened_stating(&path, chain.chain(), &requested);
    assert_eq!(stated, [Settling::Loading]);
}

/// Every derived row the store holds and every derived file it records, by table.
pub(crate) fn derived(store: &Store) -> BTreeMap<String, Vec<String>> {
    let read = store.core().db.begin_read().unwrap();
    let mut derived = BTreeMap::new();
    for table in [crate::runtime::PREPARED, crate::runtime::DURATIONS] {
        let rows = read.open_table(table).unwrap();
        let rows = rows.iter().unwrap().map(|row| {
            let (key, value) = row.unwrap();
            format!("{:?} {:?}", key.value(), value.value())
        });
        let _ = derived.insert(table.name().to_owned(), rows.collect());
    }
    let stated = store.core().state.begin_read().unwrap();
    let (main, _) = crate::state::flat::tests::facts(&stated, crate::state::flat::MAIN);
    let rows = main.iter().map(|(key, fact)| format!("{key:?} {fact:?}"));
    let _ = derived.insert(crate::state::flat::MAIN.head.name().to_owned(), rows.collect());
    let (children, _) = crate::state::flat::tests::facts(&stated, crate::state::flat::CHILDREN);
    let rows = children.iter().map(|(key, fact)| format!("{key:?} {fact:?}"));
    let _ = derived.insert(crate::state::flat::CHILDREN.head.name().to_owned(), rows.collect());
    let rows = read.open_table(code::history::IDENTITIES).unwrap();
    let rows = rows.iter().unwrap().map(|row| {
        let (key, value) = row.unwrap();
        format!("{:?} {:?}", key.value(), value.value())
    });
    let _ = derived.insert(code::history::IDENTITIES.name().to_owned(), rows.collect());
    let rows = read.open_table(<HeapPages as code::history::Family>::TABLE).unwrap();
    let rows = rows.iter().unwrap().map(|row| {
        let (key, value) = row.unwrap();
        format!("{:?} {:?}", key.value(), value.value())
    });
    let _ = derived
        .insert(<HeapPages as code::history::Family>::TABLE.name().to_owned(), rows.collect());
    let files = read.open_table(FILES).unwrap();
    let files = files.iter().unwrap().filter_map(|row| {
        let (key, record) = row.unwrap();
        let (kind, from) = key.value();
        if kind.is_derived() { Some(format!("{kind:?} {from} {:?}", record.value())) } else { None }
    });
    let _ = derived.insert(FILES.name().to_owned(), files.collect());
    derived
}

/// Opens the existing store at `directory` over the chain of `signed`.
fn open_existing_of(directory: &Path, signed: &Signed) -> Result<Arc<Store>, StoreError> {
    reader(directory, signed.chain())
}

/// Opens the existing store at `directory` over `chain` for reading only.
pub(crate) fn reader(
    directory: &Path,
    chain: crate::chain::Request,
) -> Result<Arc<Store>, StoreError> {
    Store::open_existing(
        directory,
        chain,
        Resources {
            effects: crate::sync::testing::observed,
            budgets: Budgets::DEFAULT,
            hasher: crate::SeedableRandomState::fixed(),
        },
    )
}

/// Opens `table` for writing and advances the catalogue revision in the same transaction.
pub(crate) fn advance<'write, K: redb::Key + 'static, V: redb::Value + 'static>(
    write: &'write WriteTransaction,
    table: TableDefinition<'_, K, V>,
) -> Result<Table<'write, K, V>, StoreError> {
    catalogue_changed(&mut write.open_table(CATALOGUE_REVISION)?)?;
    Ok(write.open_table(table)?)
}

/// Removes the named files from the catalogue.
pub(crate) fn forget(store: &Store, keys: &[(Kind, u32)]) {
    let mut published = store.core().facts();
    let write = store.core().db.begin_write().unwrap();
    let mut table = advance(&write, FILES).unwrap();
    for key in keys {
        assert!(table.remove(key).unwrap().is_some());
        published.remove(key);
    }
    drop(table);
    store.commit_flushed(write, published).unwrap();
}

/// The small genesis whose authority is the signed fixtures' key, so a test can justify the blocks
/// it finalizes over it.
pub(crate) fn keyed_genesis()
-> sc_consensus_grandpa::AuthoritySetHardFork<shukuzo_core::block::Block> {
    sc_consensus_grandpa::AuthoritySetHardFork {
        authorities: vec![(Signed::new().key.public().into(), 1)],
        ..spec::small_genesis()
    }
}

/// A store over [`keyed_genesis`] with its genesis imported as the state import does and the
/// blocks through `last` finalized, so a range recorded through `last` names finalized headers.
pub(crate) fn keyed_through(path: &Path, last: u32) -> Arc<Store> {
    let forks = [keyed_genesis()];
    let store = open(path, &forks);
    let (_, storage) = crate::chain::Request::try_new(
        &spec::small(&forks),
        &shukuzo_test_support::runtime::executor(),
        core::num::NonZeroU32::new(32),
        None,
    )
    .unwrap();
    let genesis = store.chain().genesis().clone();
    let finalized =
        store.authority_set().advance(slice::from_ref(&genesis), None).unwrap().unwrap();
    {
        let _import = store.import_lock().write();
        let _ = store
            .bootstrap(
                crate::genesis::rows(storage, StateVersion::V1).map(Ok),
                finalized.header(),
                None,
            )
            .unwrap();
    }
    Signed::new().finalize_through(&store, last);
    store
}

/// A store over [`keyed_genesis`] that executed none of the blocks through `target`: it warps to
/// `target`, whose state `storage` is, and backfills the headers below it, as a node that syncs a
/// recent state and receives older history does.
pub(crate) fn warped(path: &Path, target: u32, storage: sp_storage::Storage) -> Arc<Store> {
    let store = open(path, &[keyed_genesis()]);
    let chain = Signed::new();
    let root = *sp_state_machine::InMemoryBackend::<BlakeTwo256>::from((
        storage.clone(),
        StateVersion::V1,
    ))
    .root();
    let mut headers = vec![store.chain().genesis().clone()];
    while headers.len() < target as usize {
        let parent = headers.last().unwrap();
        headers.push(shukuzo_test_support::history::child(parent, parent.state_root));
    }
    headers.push(shukuzo_test_support::history::child(headers.last().unwrap(), root));
    let fragment = |header: &Header| WarpSyncFragment {
        header: header.clone(),
        justification: shukuzo_test_support::justification::decode(&chain.justify(header)),
    };
    let last = headers.last().unwrap().clone();
    store.warp(&[fragment(&headers[0]), fragment(&last)]).unwrap();
    let mut operation = store.begin_operation().unwrap();
    let _ = operation.reset_storage(storage, StateVersion::V1).unwrap();
    operation.set_block_data(last, Some(Vec::new()), None, None, NewBlockState::Final).unwrap();
    store.commit_operation(operation).unwrap();
    let _ = crate::testing::record_ancestry(
        &store,
        headers[1..headers.len() - 1]
            .iter()
            .rev()
            .map(|header| (header.clone(), Vec::new()))
            .collect(),
    )
    .unwrap();
    store
}

#[test]
fn kept_extent_serves_genesis_and_stops_at_interior_body_holes() {
    let directory = shukuzo_test_utils::directory::scratch();
    let store = keyed_through(directory.path(), 5);
    let hole_hash = sp_blockchain::HeaderBackend::hash(&*store, 3).unwrap().unwrap();
    let write = store.core.db.begin_write().unwrap();
    let _ = write
        .open_table(crate::block::BODIES)
        .unwrap()
        .remove(crate::block::Key { number: 3, hash: hole_hash.0 })
        .unwrap();
    store.commit_flushed(write, store.core.facts()).unwrap();

    let view = store.read_view();
    let head = view.finalized(None).unwrap().unwrap();
    assert_eq!(
        view.kept_extent(&head, &Entry::Extrinsics, 0..=0, import::Direction::Forward).unwrap().0,
        0..=0
    );
    let (forward, refusal) =
        view.kept_extent(&head, &Entry::Extrinsics, 0..=5, import::Direction::Forward).unwrap();
    assert_eq!(forward, 0..=2);
    assert!(matches!(refusal, Some(StoreError::MissingHistory { block: 3 })), "{refusal:?}");
    let (reverse, refusal) =
        view.kept_extent(&head, &Entry::Extrinsics, 0..=5, import::Direction::Reverse).unwrap();
    assert_eq!(reverse, 4..=5);
    assert!(matches!(refusal, Some(StoreError::MissingHistory { block: 3 })), "{refusal:?}");
    assert!(matches!(
        view.kept_extent(&head, &Entry::Extrinsics, 3..=5, import::Direction::Forward),
        Err(StoreError::MissingHistory { block: 3 })
    ));
}

#[test]
fn genesis_is_found_by_its_hash_before_the_backfill_ends() {
    let directory = shukuzo_test_utils::directory::scratch();
    let top = [(b"key".to_vec(), b"value".to_vec())].into();
    let storage = sp_storage::Storage { top, children_default: Default::default() };
    let store = warped(directory.path(), 3, storage);
    let genesis = store.chain().genesis_hash();
    // reason: a warp records no number for genesis, and the backfill does so only at its end.
    let write = store.core.db.begin_write().unwrap();
    let _ = write.open_table(KEY_LOOKUP).unwrap().remove(genesis.0).unwrap().unwrap();
    store.commit_flushed(write, store.core.facts()).unwrap();
    let view = store.read_view();
    let finalized = |hash| view.finalized(Some(&sp_runtime::generic::BlockId::Hash(hash)));
    assert_eq!(finalized(genesis).unwrap().unwrap().hash(), genesis);
    let missing = H256::repeat_byte(9);
    assert!(matches!(
        finalized(missing),
        Err(StoreError::UnknownBlock { hash }) if hash == missing
    ));
}

#[test]
fn packed_block_changes_page_through_rows_larger_than_the_page() {
    let chain = Signed::new();
    let directory = shukuzo_test_utils::directory::scratch();
    let store = chain.open(directory.path(), None);
    let parent = chain.headers[0].clone();
    let k1 = b"packed_k1".to_vec();
    let k2 = b"packed_k2".to_vec();
    let v1 = vec![1_u8; 24];
    let v2 = vec![2_u8; 200];
    let header = backend::tests::import_child(
        &store,
        &parent,
        vec![(k1.clone(), Some(v1.clone())), (k2.clone(), Some(v2.clone()))],
        Vec::new(),
        NewBlockState::Best,
    );
    backend::tests::finalize(&store, &[&header], chain.justify(&header), Vec::new()).unwrap();
    chain.finalize_through(&store, header.number + limits::SEGMENT_BLOCKS);
    assert!(
        !store
            .core
            .published
            .load()
            .sources
            .iter()
            .any(|(_, range, _)| range.contains(&header.number))
    );

    let page = |hash: &H256, after: Option<&[u8]>, max_bytes| {
        let mut rows = Vec::new();
        let mut charge = shukuzo_core::memory::Charge::default();
        let more = store
            .block_changes(hash, after, max_bytes, &mut charge, &mut |key, value| {
                rows.push((key.to_vec(), value.map(<[u8]>::to_vec)));
            })
            .unwrap();
        (more, rows)
    };
    let first = (Some(true), vec![(k1.clone(), Some(v1.clone()))]);
    assert_eq!(page(&header.hash(), None, 10), first, "a page holds at least one row");
    // reason: the page has room left after its first row, but less than the second row takes.
    let max_bytes = k1.len() + v1.len() + size_of::<(Vec<u8>, Option<Vec<u8>>)>() + 5;
    assert_eq!(page(&header.hash(), None, max_bytes), first);
    assert_eq!(page(&header.hash(), Some(&k1), max_bytes), (Some(false), vec![(k2, Some(v2))]));
    assert_eq!(page(&store.chain().genesis_hash(), None, 4096), (None, vec![]));
}

fn genesis_with_child(chain: &Signed) -> (sp_storage::Storage, Header) {
    let genesis = chain.headers[0].clone();
    let child = ChildInfo::new_default(b"genesis_child");
    let mut storage = sp_storage::Storage::default();
    let _ = storage
        .top
        .insert(sp_storage::well_known_keys::CODE.to_vec(), chain.chain().code().blob().to_vec());
    let mut child_data = BTreeMap::new();
    for index in 0..80_u8 {
        let _ = storage.top.insert(vec![0x10, index], vec![1; 40]);
        let _ = child_data.insert(vec![0x20, index], vec![2; 40]);
    }
    let _ = storage.children_default.insert(
        child.storage_key().to_vec(),
        sp_storage::StorageChild { data: child_data, child_info: child },
    );
    let root = crate::genesis::Rooted::try_new(storage.clone(), StateVersion::V1).unwrap().root();
    (storage, Header { state_root: root, ..genesis })
}

fn assert_store_head(
    store: &Store,
    header: &Header,
    mode: crate::HeadTrie,
    children: &[&[u8]],
) -> H256 {
    let at = crate::block::Key { number: header.number, hash: header.hash().0 };
    let published = store.core.published.load();
    let head = published.published.held.branch(&at).unwrap().head().unwrap();
    assert_eq!(head.main.mode(), mode);
    crate::nodes::head::tests::assert_canonical_layout(&head.main);
    for child in children {
        let trie = head.children.get(*child).unwrap();
        assert_eq!(trie.mode(), mode);
        crate::nodes::head::tests::assert_canonical_layout(trie);
    }
    *head.main.root()
}

fn check_store_head_trie_mode(mode: crate::HeadTrie) {
    let mut chain = Signed::new();
    let (storage, genesis_header) = genesis_with_child(&chain);
    chain.headers[0] = genesis_header.clone();
    let request = chain.chain();
    let directory = shukuzo_test_utils::directory::scratch();
    let open = || {
        Store::open(
            directory.path(),
            request.clone(),
            None,
            Resources {
                hasher: crate::SeedableRandomState::fixed(),
                effects: crate::sync::testing::observed,
                budgets: Budgets { head_trie: mode, ..Budgets::DEFAULT },
            },
            None,
            &crate::testing::RANDOMNESS,
        )
        .unwrap()
    };
    let store = open();
    let mut operation = store.begin_operation().unwrap();
    assert_eq!(
        operation.set_genesis_state(storage, true, StateVersion::V1).unwrap(),
        genesis_header.state_root
    );
    operation
        .set_block_data(genesis_header.clone(), Some(Vec::new()), None, None, NewBlockState::Final)
        .unwrap();
    {
        let _import = store.import_lock().write();
        store.commit_operation(operation).unwrap();
    }
    let _ = assert_store_head(&store, &genesis_header, mode, &[b"genesis_child"]);

    let later_child = ChildInfo::new_default(b"later_child");
    let later_writes = (0..80_u8).map(|index| (vec![0x30, index], Some(vec![3; 40]))).collect();
    let header = backend::tests::import_child(
        &store,
        &genesis_header,
        vec![(b"k1".to_vec(), Some(vec![4; 40]))],
        vec![(later_child.storage_key().to_vec(), later_writes)],
        NewBlockState::Best,
    );
    backend::tests::finalize(&store, &[&header], chain.justify(&header), Vec::new()).unwrap();
    let tip = header.number + limits::SEGMENT_BLOCKS;
    chain.finalize_through(&store, tip);
    let (_, tip_hash) = store.head().unwrap();
    let tip_header = sc_client_api::HeaderBackend::header(&*store, tip_hash).unwrap().unwrap();
    let expected_root =
        assert_store_head(&store, &tip_header, mode, &[b"genesis_child", b"later_child"]);
    drop(store);

    let reopened = open();
    assert_eq!(
        assert_store_head(&reopened, &tip_header, mode, &[b"genesis_child", b"later_child"]),
        expected_root
    );
}

#[test]
fn store_preserves_head_trie_mode_across_genesis_import_and_reopen() {
    for mode in [crate::HeadTrie::Full, crate::HeadTrie::Compact] {
        check_store_head_trie_mode(mode);
    }
}
