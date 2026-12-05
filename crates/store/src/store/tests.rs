mod faults;
pub(crate) mod finalization;
mod overlay;
pub(crate) mod recovery;
mod writes;

pub(crate) use crate::store::tests::faults::PowerLoss;

thread_local! {
    /// The redb read transactions reads on this thread began.
    #[expect(clippy::disallowed_types, reason = "a counter of one thread, read by that thread's test")]
    pub(crate) static READ_TRANSACTIONS: core::cell::Cell<usize> = const { core::cell::Cell::new(0) };
    /// The redb tables reads on this thread opened.
    #[expect(clippy::disallowed_types, reason = "a counter of one thread, read by that thread's test")]
    pub(crate) static TABLE_OPENS: core::cell::Cell<usize> = const { core::cell::Cell::new(0) };
    /// Headers decoded by the finalized-header reader on this thread.
    #[expect(clippy::disallowed_types, reason = "a counter of one thread, read by that thread's test")]
    pub(crate) static FINALIZED_HEADER_DECODES: core::cell::Cell<usize> = const { core::cell::Cell::new(0) };
}

impl GenerationQueue {
    /// The frozen generations, oldest first: every queued one but the active.
    pub(crate) fn frozen_generations(&self) -> impl Iterator<Item = &LiveGeneration> {
        self.generations.iter().filter(|generation| self.active != Some(generation.ordinal))
    }
}

thread_local! {
    static HELD: Arc<crate::state::NonCanonicalOverlay> =
        Arc::new(crate::state::NonCanonicalOverlay::unbounded());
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
                crate::changes::Journal::default(),
            )
            .unwrap()
        })
        .collect()
}

#[expect(
    clippy::multiple_inherent_impl,
    reason = "the methods only the tests call live beside them, not among the store's own"
)]
impl Store {
    pub(crate) fn replace_authorities(&self, authorities: AuthoritySet) {
        let mut next = self.core.facts();
        next.authorities = Arc::new(authorities);
        self.core.install(self.core.opened(next).unwrap());
    }

    /// Installs the current publication with `facts` changed over the last commit's read,
    /// whose METADATA they may then contradict.
    pub(crate) fn publish_facts(&self, facts: impl FnOnce(&mut Published)) {
        let mut next = self.core.facts();
        facts(&mut next);
        let read = self.core.db.begin_read().unwrap();
        let commit = self.core.identifier().unwrap();
        self.core.install(self.core.publication(next, commit, read).unwrap());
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
    let path = store.core.directory.join("paused.redb");
    let _ = fs::copy(store.core.directory.join("store.redb"), &path).unwrap();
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
    core.db = Arc::new(db);
    let published = core.facts();
    core.install(core.opened(published).unwrap());
    let chain = Arc::clone(&store.chain);
    #[expect(
        clippy::disallowed_types,
        reason = "the runtime cache keeps a weak handle to the store that owns it, so it cannot keep the store alive"
    )]
    let store = Arc::new_cyclic(|this| Store {
        runtimes: Arc::new(runtime::Cache::new(&chain, Weak::clone(this), BTreeMap::new())),
        ..store
    });
    (store, io, entering, resume)
}

pub(crate) const OPEN_FILES: core::num::NonZeroU32 = core::num::NonZeroU32::new(1024).unwrap();

/// Opens the store at `path` over the test chain, leaving the pruning undecided.
fn open_unpruned(path: &Path) -> Result<Arc<Store>, StoreError> {
    Store::open(
        path,
        chain(&[spec::small_genesis()]),
        Vec::new(),
        None,
        Resources {
            hasher: crate::SeedableRandomState::fixed(),
            pools: pools(),
            budgets: Budgets { cache_bytes: 64 << 20_u32, open_files: OPEN_FILES },
        },
        None,
        &crate::testing::RANDOMNESS,
    )
}

/// Finalizes `header` through `authority` and commits it with an empty body.
fn commit_header(store: &Store, authority: &mut AuthoritySet, header: &Header) {
    let finalized = authority.advance(slice::from_ref(header), None).unwrap().unwrap();
    let _import_guard = store.import_lock().write();
    let _ = store
        .commit(
            Candidate {
                changes: Unfinalized::new(
                    header.clone(),
                    Vec::new(),
                    Vec::new(),
                    StateVersion::V1,
                    crate::Parents::seeded(crate::SeedableRandomState::fixed()),
                ),
                body: shukuzo_test_support::history::empty_body(),
                version: StateVersion::V1,
            },
            &finalized,
        )
        .unwrap();
}

/// The changes of block `number` with no rows.
fn empty_changes(number: u32) -> Arc<crate::changes::Changes> {
    Arc::new(
        crate::changes::Changes::new(number, StateVersion::V1, Vec::new(), Vec::new(), Vec::new())
            .unwrap(),
    )
}

/// The changes of block `number` with one large row.
fn large_changes(number: u32) -> Arc<crate::changes::Changes> {
    Arc::new(
        crate::changes::Changes::new(
            number,
            StateVersion::V1,
            vec![(Vec::from(b"key"), Some(vec![0; 1 << 20]))],
            Vec::new(),
            Vec::new(),
        )
        .unwrap(),
    )
}

/// The changes of block `number` with one row holding the number.
fn numbered_changes(number: u32) -> Arc<crate::changes::Changes> {
    Arc::new(
        crate::changes::Changes::new(
            number,
            StateVersion::V1,
            vec![(Vec::from(b"key"), Some(Vec::from(number.to_le_bytes())))],
            Vec::new(),
            Vec::new(),
        )
        .unwrap(),
    )
}

/// Upper bound, in bytes, of the small files the tests read back.
const SMALL_FILE_BYTES: u64 = 1 << 20;

/// The bytes of the small file at `path`.
fn read_small(path: &Path) -> Vec<u8> {
    let mut bytes = Vec::new();
    let file = fs::File::open(path).unwrap();
    let _ =
        std::io::Read::read_to_end(&mut std::io::Read::take(file, SMALL_FILE_BYTES), &mut bytes)
            .unwrap();
    bytes
}

/// Opens the store at `path` over `chain`, leaving the pruning undecided.
fn open_arc(path: &Path, chain: Arc<crate::chain::Request>) -> Arc<Store> {
    Store::open(
        path,
        chain,
        Vec::new(),
        None,
        Resources {
            hasher: crate::SeedableRandomState::fixed(),
            pools: pools(),
            budgets: Budgets { cache_bytes: 64 << 20_u32, open_files: OPEN_FILES },
        },
        None,
        &crate::testing::RANDOMNESS,
    )
    .unwrap()
}

/// Opens the store at `path` over the test chain asking for `requested` blocks per file.
fn open_requested(path: &Path, requested: u32) -> Result<Arc<Store>, StoreError> {
    Store::open(
        path,
        crate::chain::tests::chain_with_blocks_per_file(&[spec::small_genesis()], requested),
        Vec::new(),
        Some(Pruning::default()),
        Resources {
            hasher: crate::SeedableRandomState::fixed(),
            pools: pools(),
            budgets: Budgets { cache_bytes: 64 << 20_u32, open_files: OPEN_FILES },
        },
        None,
        &crate::testing::RANDOMNESS,
    )
}

use super::*;

use hash_db::HashDB as _;
use sc_client_api::backend::{Backend as _, BlockImportOperation as _, NewBlockState};
use shukuzo_core::merkle::{EMPTY_TRIE_ROOT, Key, RawRow};
use shukuzo_test_support::{generated, spec};
use sp_core::Pair as _;
use sp_runtime::traits::{BlakeTwo256, Hash as _};
use sp_state_machine::{Backend as _, IterArgs};
use sp_trie::{LayoutV0, LayoutV1, MemoryDB, TrieConfiguration as _, TrieDBBuilder};

use crate::chain::tests::chain;
use crate::file::{File, Range, Storage};
use crate::finality::WarpSyncFragment;
use crate::nodes::tests::{clear, snapshot};
pub(crate) use crate::store::backend::tests::{
    Signed, finalize, held_chain, import, update_storage,
};

impl Store {
    pub(crate) fn commit_unfinalized(&self, write: WriteTransaction) -> Result<(), StoreError> {
        self.core.publish(write, self.core.facts(), Durability::Unflushed)
    }
}

/// Whether the current publication is the only holder of every live identity: each one is
/// named by its catalogue and held once per record naming it, and once more per changes file
/// its range record names, so no reader or writer kept one.
pub(crate) fn only_published(store: &Store) -> bool {
    let published = store.core.published.load_full();
    let mut records = BTreeMap::<H256, usize>::new();
    for record in published.published.catalogue.values() {
        *records.entry(record.record().file.hash()).or_insert(0) += 1;
    }
    let pins = store.core.pins.lock();
    pins.iter().all(|(hash, identity)| Some(&identity.strong_count()) == records.get(hash))
        && records.keys().all(|hash| pins.contains_key(hash))
}

/// Freezes the active generation, as its file range's end or its block count would.
pub(crate) fn freeze(store: &Store) {
    store.overlay.write().active = None;
}

/// The journal of block `key` the store holds in memory: a held or displaced block's, or a
/// finalized one's in a generation not yet drained.
pub(crate) fn journal(store: &Store, key: &crate::block::Key) -> Option<crate::changes::Journal> {
    handle(store, key).map(|handle| handle.journal().unwrap().clone())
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

/// The node bytes an indexed journal holds at SDK prefixed `key`.
pub(crate) fn journal_node(store: &Store, key: &[u8]) -> Option<Vec<u8>> {
    store.core.held.node(key).unwrap()
}

/// Freezes the active generation, then drains the oldest frozen one alone.
pub(crate) fn drain(store: &Store) {
    freeze(store);
    let oldest = store
        .overlay
        .read()
        .frozen()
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

/// A store is named only after its state database, so an existing store without one lost
/// it: opening refuses it rather than create empty flat rows, which would answer every key
/// the key indexes do not hold as absent.
#[test]
fn open_refuses_a_store_without_its_state_database() {
    let directory = shukuzo_test_utils::directory::scratch();
    drop(open_unpruned(directory.path()).unwrap());
    fs::remove_file(directory.path().join(view::FILE)).unwrap();
    // reason: the assertion is the refusal itself.
    let error = open_unpruned(directory.path()).expect_err("opening refuses the store");
    assert!(
        matches!(error, StoreError::MissingEntry { ref name } if name.ends_with(view::FILE)),
        "{error:?}"
    );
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
    let created = open_arc(
        directory.path(),
        Arc::new(
            crate::chain::Request::new(
                &document,
                &crate::chain::tests::executor(),
                core::num::NonZeroU32::new(64),
            )
            .unwrap()
            .0,
        ),
    );
    assert_eq!(created.chain().blocks_per_file(), 64);
    drop(created);
    let request = Arc::new(
        crate::chain::Request::new(&document, &crate::chain::tests::executor(), None).unwrap().0,
    );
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
            .open_table(METADATA)
            .unwrap()
            .get(0)
            .unwrap()
            .unwrap()
            .value();
        assert_eq!(version, 3, "a file range length does not change format identity");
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
        let error = open_requested(directory.path(), length + SEGMENT_BLOCKS)
            .expect_err("reopen must refuse a different range length");
        assert_eq!(error.kind(), crate::ErrorKind::Request);
        assert!(
            matches!(error, StoreError::BlocksPerFileMismatch { stored } if stored == length),
            "{error:?}"
        );
        assert_eq!(read_small(&marker), b"unrecovered");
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
    let blocks_per_file = SEGMENT_BLOCKS;
    let mut overlay = GenerationQueue::new(Arc::new(Event::new()), blocks_per_file);
    let unfinalized = u32::try_from(crate::UNFINALIZED_BLOCKS).unwrap();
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
    use crate::generation::{Direction, tests::changes};

    let entry = Entry::Main(Entry::of(b"a").into_owned());
    let mut overlay = GenerationQueue::new(Arc::new(Event::new()), SEGMENT_BLOCKS);
    let (first_next, first_replacement) = overlay.prepare(&held(&[changes(0)])).unwrap();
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
                .ordered_next(Some(&entry), None, 0..=0, None, Direction::Forward, |_, _, _| {
                    let _ = parked.wait();
                    let _ = release.wait();
                    Ok(())
                })
                .unwrap()
        });
        let _ = parked.wait();
        let (successor, successor_root) = overlay.prepare(&held(&[changes(1)])).unwrap();
        assert!(successor_root.is_some(), "finality installs a successor root");
        overlay.install(successor, successor_root);
        overlay.active = None;
        overlay.drained(ordinal);
        let (last_next, last_replacement) = overlay.prepare(&held(&[changes(2)])).unwrap();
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
fn blocks_per_file_bounds_named_chunks() {
    for length in [32, 64, 256, 4096] {
        let overlay = GenerationQueue::new(Arc::new(Event::new()), length);
        assert_eq!(overlay.blocks_per_file, length);
        assert!(length.is_multiple_of(SEGMENT_BLOCKS));
        assert_eq!(crate::UNFINALIZED_BLOCKS, 1024);
    }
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
                &finalized,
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
        // reason: early freezing avoids `SEGMENT_BLOCKS` empty commits while keeping the real
        // generation, its complete Changes and range, and the production drain writer.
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
/// `SEGMENT_BLOCKS` and a file boundary freezes at each count boundary and at the file
/// boundary, whatever their bytes.
#[test]
fn generations_freeze_by_count_across_a_batch_and_a_file_boundary() {
    let overlay = GenerationQueue::new(Arc::new(Event::new()), 128);
    let boundary = overlay.blocks_per_file;
    let first = boundary - 2 * SEGMENT_BLOCKS - 10;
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
            first..=boundary - 2 * SEGMENT_BLOCKS - 1,
            boundary - 2 * SEGMENT_BLOCKS..=boundary - SEGMENT_BLOCKS - 1,
            boundary - SEGMENT_BLOCKS..=boundary - 1,
            boundary..=last,
        ]
    );
    assert_eq!(next.active, Some(3));
    assert!(
        next.generations.iter().take(3).all(
            |LiveGeneration { ordinal: _, blocks: _, generation }| generation
                .payloads()
                .is_some_and(|payloads| !payloads.is_empty())
        ),
        "each frozen generation keeps its payloads"
    );
}

#[test]
fn overlay_preparation_preserves_live_roots_ranges_and_ordinals_until_install() {
    let mut overlay = GenerationQueue::new(Arc::new(Event::new()), 128);
    let start = SEGMENT_BLOCKS - 3;
    let (first_next, first_replacement) =
        overlay.prepare(&held(&[numbered_changes(start)])).unwrap();
    overlay.install(first_next, first_replacement);
    let original = Arc::clone(&overlay.generations[0].generation);
    let original_payloads = original.payloads().map(|payloads| payloads.len());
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
    assert_eq!(original.payloads().map(|payloads| payloads.len()), original_payloads);
    assert_eq!(read(&original, start + 2), crate::generation::tests::Lookup::Found(start));
    assert_eq!(
        read(&replacement.as_ref().unwrap().candidate, start + 2),
        crate::generation::tests::Lookup::Found(start + 2)
    );
    // Dropping an unpublished candidate leaves the live overlay unchanged.
    drop(replacement);
    drop(next);
    assert_eq!(original.payloads().map(|payloads| payloads.len()), original_payloads);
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
    Err(StoreError::Remove(std::io::Error::from(std::io::ErrorKind::PermissionDenied)))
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
                    scope.spawn(move || shared.core.lease(number).number())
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
            assert!(store.core.claim_below(u32::MAX).is_none(), "a claim is already held");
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
        let waiter = scope.spawn(move || store.core.lease(7).number());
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
    let budget = Arc::new(shukuzo_core::memory::Budget::new(limit).unwrap());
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
        let head = Finalized::retained(&header, &header.hash(), None, None).unwrap();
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
            entries: Some(BTreeSet::from([entry.clone()])),
            blocks: 0..=header.number,
        }];
        let held = store.history(&head, &inputs, Some(&budget)).unwrap();
        charges.push(limit - budget.remaining_shared());
        drop(held);
        assert_eq!(budget.remaining_shared(), limit);
    }

    assert_eq!(charges, [charges[0]; 3]);
    assert!(charges[0] <= 256 << 10, "{charges:?}");
}

#[test]
fn aborted_catalogue_candidate_never_replaces_current_publication() {
    let directory = shukuzo_test_utils::directory::scratch();
    let store = open(directory.path(), &[spec::small_genesis()]);
    let original = store.core.published.load_full();
    let key = (Kind::Chain(file::Chain::Block), 1);
    let row = Record {
        file: File::import(&mut &b"aborted catalogue"[..]).unwrap(),
        range: Range::Changes(1..=1),
        crc: 0,
        writes: file::LogicalWrites::default(),
    };
    {
        let candidate_write = store.core.db.begin_write().unwrap();
        let mut candidate_next = original.published.clone();
        candidate_next.insert(&store.core, &key, &row).unwrap();
        let _ = advance(&candidate_write, FILES).unwrap().insert(key.clone(), row.clone()).unwrap();
        let candidate = store.core.next_facts(candidate_next, &candidate_write).unwrap();
        assert_eq!(candidate.catalogue.get(&key).map(pin::Kept::record), Some(&row));
    }
    let published = store.core.published.load_full();
    let published_read = &published.read;
    assert!(Arc::ptr_eq(&original, &published));
    assert!(published_read.open_table(FILES).unwrap().get(key.clone()).unwrap().is_none());
    let write = store.core.db.begin_write().unwrap();
    let mut next = published.published.clone();
    next.insert(&store.core, &key, &row).unwrap();
    let _ = advance(&write, FILES).unwrap().insert(key.clone(), row.clone()).unwrap();
    store.commit_flushed(write, next).unwrap();
    let current = store.core.published.load_full();
    let current_read = &current.read;
    assert!(original.published.catalogue.get(&key).is_none());
    assert_eq!(current.published.catalogue.get(&key).map(pin::Kept::record), Some(&row));
    assert_eq!(current_read.open_table(FILES).unwrap().get(key).unwrap().unwrap().value(), row);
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
fn failed_best_head_commit_sends_nothing() {
    use tokio::sync::broadcast::error::TryRecvError;

    let directory = shukuzo_test_utils::directory::scratch();
    let signed = Signed::bootstrapped(Vec::new());
    let store = signed.open(directory.path(), None);
    let held = held_chain(&signed, &store, 2);
    let (store, io, _, _) = with_backend(store);
    let (current, mut updates) = store.subscribe_best_heads();
    assert_eq!(current, (held[1].number, held[1].hash()));

    let mut operation = store.begin_operation().unwrap();
    operation.mark_head(held[0].hash()).unwrap();
    {
        let mut backend = io.backend.lock();
        backend.file = fs::File::open(&backend.path).unwrap();
    }
    assert!(store.commit_operation(operation).is_err());
    assert_eq!(updates.try_recv(), Err(TryRecvError::Empty));
    assert_eq!(store.subscribe_best_heads().0, current);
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
    let mut backend = io.backend.lock();
    backend.file = fs::File::open(&backend.path).unwrap();
    drop(backend);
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

/// A failed write of one imported block ends the store's progress as a failed batch flush does:
/// every wait returns the failure the commit met, and the SDK's error carries its text.
#[test]
fn failed_block_commit_ends_store_progress_with_its_error() {
    let directory = shukuzo_test_utils::directory::scratch();
    let signed = Signed::bootstrapped(Vec::new());
    let store = signed.open(directory.path(), None);
    let held = held_chain(&signed, &store, 2);
    let (store, io, _, _) = with_backend(store);
    let mut operation = store.begin_operation().unwrap();
    operation.mark_head(held[0].hash()).unwrap();
    refuse_writes(&io);
    let error = store.commit_operation(operation).unwrap_err();
    ended_with(&store, &error);
}

/// An auxiliary write the SDK makes outside an operation ends the store's progress with its
/// failed commit, as a block commit does.
#[test]
fn failed_aux_commit_ends_store_progress_with_its_error() {
    let directory = shukuzo_test_utils::directory::scratch();
    let (store, io, _, _) = with_backend(Signed::new().open(directory.path(), None));
    refuse_writes(&io);
    let pair = (b"key".as_slice(), b"value".as_slice());
    let error = sc_client_api::AuxStore::insert_aux(&*store, [&pair], []).unwrap_err();
    ended_with(&store, &error);
}

/// A revert ends the store's progress with its failed commit, as a block commit does.
#[test]
fn failed_revert_commit_ends_store_progress_with_its_error() {
    let directory = shukuzo_test_utils::directory::scratch();
    let signed = Signed::bootstrapped(Vec::new());
    let store = signed.open(directory.path(), None);
    let _ = held_chain(&signed, &store, 2);
    let (store, io, _, _) = with_backend(store);
    refuse_writes(&io);
    let error = store.revert(1, false).unwrap_err();
    ended_with(&store, &error);
}

/// A query's record of the block time order ends the store's progress with its failed commit,
/// which the query alone would report and the next write meet as an earlier failure.
#[test]
fn failed_time_order_commit_ends_store_progress_with_its_error() {
    let directory = shukuzo_test_utils::directory::scratch();
    let (store, io, _, _) = with_backend(Signed::new().open(directory.path(), None));
    refuse_writes(&io);
    let error = store.record_block_time_order(BlockTimeOrder::Verified(5)).unwrap_err();
    ended_with(&store, &error);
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

/// A commit whose publication cannot be read does not happen: the store and its database stay at
/// the last publication, so the store never goes on behind its disk.
#[test]
fn unreadable_code_history_refuses_the_commit_it_would_publish() {
    let directory = shukuzo_test_utils::directory::scratch();
    let store = Signed::new().open(directory.path(), None);
    assert!(store.core.published.load().published.finalized.is_some());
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
        matches!(&refused, StoreError::OpenTable(error)
            if matches!(error.as_ref(), redb::TableError::TableTypeMismatch { table: _, key: _, value: _ })),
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

#[test]
fn head_point_read_performs_one_btree_get() {
    let directory = shukuzo_test_utils::directory::scratch();
    let signed = Signed::new();
    let store = signed.open(directory.path(), None);
    let state = store.state().unwrap();
    let write = store.core.db.begin_write().unwrap();
    let _ = write.delete_table(CATALOGUE_REVISION).unwrap();
    let _ = write.delete_table(RESUME).unwrap();
    write.commit().unwrap();
    // The head's flat get must be independent of the two rows kept only for reopening.
    let value = state.storage(sp_storage::well_known_keys::CODE);
    assert!(value.is_ok(), "head point preparation reads a persisted watermark");
    assert_eq!(value.unwrap(), Some(runtime_code()));
}

/// Work an open's recovery removes, seeded in the store at `directory`: scratch in `pending`, an
/// unreferenced file and a node writer's temporary, each with its bytes.
fn disposable(directory: &Path) -> [(PathBuf, &'static [u8]); 3] {
    let pending = directory.join("pending");
    fs::create_dir_all(&pending).unwrap();
    let nodes = directory.join(crate::nodes::file::DIRECTORY);
    let seeded = [
        (pending.join("sentinel"), b"pending bytes".as_slice()),
        (directory.join("a".repeat(64)), b"unreferenced bytes".as_slice()),
        (
            nodes.join(format!("{}aB3dE6", crate::nodes::file::TEMPORARY)),
            b"temporary bytes".as_slice(),
        ),
    ];
    for (path, bytes) in &seeded {
        fs::write(path, bytes).unwrap();
    }
    seeded
}

/// Whether each of `seeded` still holds its bytes.
fn kept(seeded: &[(PathBuf, &[u8])]) -> bool {
    seeded.iter().all(|(path, bytes)| path.exists() && read_small(path) == *bytes)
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
    document["shukuzo"]["timestamp"] =
        serde_json::json!([H256::repeat_byte(3), scale_info::TypeDefPrimitive::U64]);
    let (changed, _) = crate::chain::Request::new(
        &serde_json::to_vec(&document).unwrap(),
        &crate::chain::tests::executor(),
        core::num::NonZeroU32::new(32),
    )
    .unwrap();
    let before = stored_tables(directory.path());
    assert!(!before.is_empty(), "the store records closed files");
    let result = Store::open(
        directory.path(),
        changed,
        Vec::new(),
        None,
        Resources {
            hasher: crate::SeedableRandomState::fixed(),
            pools: Pools {
                state: Arc::new(rayon::ThreadPoolBuilder::new().num_threads(1).build().unwrap()),
                closing: Arc::new(rayon::ThreadPoolBuilder::new().num_threads(1).build().unwrap()),
                sync: crate::sync::testing::observed,
            },
            budgets: Budgets { cache_bytes: 64 << 20_u32, open_files: OPEN_FILES },
        },
        None,
        &crate::testing::RANDOMNESS,
    );
    assert!(matches!(result, Err(StoreError::ChainSpecMismatch { block: _ })));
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

/// Refusal of layout 1 leaves the stored policy and the old span table intact.
#[test]
fn opening_the_fold_layout_preserves_the_recorded_policy() {
    let directory = shukuzo_test_utils::directory::scratch();
    let signed = Signed::new();
    let store = signed.open(directory.path(), Some(1000));
    let old: TableDefinition<'_, u32, (u32, &[u8])> = TableDefinition::new("availability_folded");
    let write = store.core.db.begin_write().unwrap();
    let _ = write.open_table(METADATA).unwrap().insert(0, 1).unwrap();
    let marker = b"old span".as_slice();
    let _ = write.open_table(old).unwrap().insert(0, (7, marker)).unwrap();
    write.commit().unwrap();
    drop(store);

    let before = recorded_policy(directory.path());
    let error = Store::open(
        directory.path(),
        signed.chain(),
        Vec::new(),
        Some(Pruning {
            states: core::num::NonZeroU32::new(1),
            blocks: core::num::NonZeroU32::new(1),
        }),
        Resources {
            hasher: crate::SeedableRandomState::fixed(),
            pools: pools(),
            budgets: Budgets { cache_bytes: 64 << 20_u32, open_files: OPEN_FILES },
        },
        None,
        &crate::testing::RANDOMNESS,
    )
    .expect_err("layout 1 must be refused");
    assert!(matches!(error, StoreError::UnsupportedVersion { found: Some(1) }));
    assert_eq!(recorded_policy(directory.path()), before);

    let db = Database::open(directory.path().join("store.redb")).unwrap();
    let read = db.begin_read().unwrap();
    let table = read.open_table(old).unwrap();
    assert_eq!(table.get(0).unwrap().unwrap().value(), (7, marker));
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
            Vec::new(),
            Some(Pruning {
                states: core::num::NonZeroU32::new(1),
                blocks: core::num::NonZeroU32::new(1),
            }),
            Resources {
                hasher: crate::SeedableRandomState::fixed(),
                pools: pools(),
                budgets: Budgets { cache_bytes: 64 << 20_u32, open_files: OPEN_FILES },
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
                    StoreError::OpenTable(source)
                        if matches!(**source, redb::TableError::TableTypeMismatch { table: _, key: _, value: _ })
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
    // reason: an earlier release stored a selection of items beside the window; this one
    // refuses that store whatever the request.
    let selected = (
        Some(BTreeMap::from([(
            Entry::Main(Entry::of(b"First").into_owned()),
            String::from("Public.First"),
        )])),
        None::<core::num::NonZeroU32>,
    );
    {
        let db = Database::open(directory.path().join("store.redb")).unwrap();
        let write = db.begin_write().unwrap();
        let _ = write.open_table(PRUNING).unwrap().insert(0, selected.encode().as_slice()).unwrap();
        write.commit().unwrap();
    }
    let selected_before = stored_tables(directory.path());
    for requested in [None, Some(Pruning::default())] {
        let refused = reopen_refused(directory.path(), &forks, requested);
        assert!(matches!(refused, StoreError::UnsupportedPruning), "{refused:?}");
        assert!(
            stored_tables(directory.path()) == selected_before,
            "recovery mutated the store before refusing"
        );
        assert!(kept(&seeded), "a refused open removed disposable work");
    }
}

/// A files row as bytes: its kind, first block and record.
type FileRow = (Vec<u8>, u32, Vec<u8>);

/// The files rows of the store at `directory`, as bytes.
fn stored_tables(directory: &Path) -> Vec<FileRow> {
    const STORED: TableDefinition<'_, (Stored<Kind>, u32), Record> = TableDefinition::new("files");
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
        Vec::new(),
        requested,
        Resources {
            hasher: crate::SeedableRandomState::fixed(),
            pools: pools(),
            budgets: Budgets { cache_bytes: 64 << 20_u32, open_files: OPEN_FILES },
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
                next_authorities: vec![(next.public(), 1)],
                delay: 0,
            },
        )
        .encode(),
    )
}

/// The chain and the genesis storage that the chain document `document` describes.
fn chain_of(document: &serde_json::Value) -> (crate::chain::Request, sp_storage::Storage) {
    crate::chain::Request::new(
        &serde_json::to_vec(document).unwrap(),
        &crate::chain::tests::executor(),
        core::num::NonZeroU32::new(32),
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
        Vec::new(),
        None,
        Resources {
            hasher: crate::SeedableRandomState::fixed(),
            pools: pools(),
            budgets: Budgets { cache_bytes: 1 << 20_u32, open_files: OPEN_FILES },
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
                    current_authorities: vec![(keys[1].public(), 1)],
                    set_id: 1,
                    pending_standard_changes: finality::record::ForkTree::default(),
                    pending_forced_changes: Vec::new(),
                    authority_set_changes: Vec::new(),
                }
                .encode(),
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
        Vec::new(),
        None,
        Resources {
            hasher: crate::SeedableRandomState::fixed(),
            pools: pools(),
            budgets: Budgets { cache_bytes: 1 << 20_u32, open_files: OPEN_FILES },
        },
        None,
        &crate::testing::RANDOMNESS,
    )
    .err()
    .unwrap();
    assert_eq!(error.kind(), crate::ErrorKind::Request);
    assert!(matches!(error, StoreError::CheckpointMismatch), "{error:?}");
    assert!(stored_tables(directory.path()) == before, "a refused open changed the files table");
    assert!(kept(&seeded), "a refused open removed disposable work");
    let reopened = Store::open(
        directory.path(),
        chain_of(&document).0,
        Vec::new(),
        None,
        Resources {
            hasher: crate::SeedableRandomState::fixed(),
            pools: pools(),
            budgets: Budgets { cache_bytes: 1 << 20_u32, open_files: OPEN_FILES },
        },
        None,
        &crate::testing::RANDOMNESS,
    )
    .unwrap();
    drop(reopened);
    assert!(removed(&seeded), "an accepted open keeps disposable work");
}

pub(crate) fn merkle_from_trie(
    db: &MemoryDB<BlakeTwo256>,
    root: &H256,
    entries: &[Vec<u8>],
) -> MerkleValues {
    use trie_db::TrieDBNodeIterator;
    use trie_db::node::{Node, Value};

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
    MerkleValues::new(rows).unwrap()
}

/// Writes the `metadata` rows `initialize` writes, for a database built without a store.
pub(crate) fn metadata(db: &Database) {
    let write = db.begin_write().unwrap();
    {
        let mut metadata = write.open_table(METADATA).unwrap();
        let _ = metadata.insert(GENERATION, 0).unwrap();
        let _ = metadata.insert(OPEN, 0).unwrap();
        let _ = metadata.insert(FLAT_ROWS, crate::state::flat::VERSION).unwrap();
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
    published.view = Arc::new(view::View::new(&store.core.state).unwrap());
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

/// Whether the store's header-metadata cache holds `hash`.
pub(crate) fn caches_header_metadata(store: &Store, hash: &H256) -> bool {
    store.header_metadata.header_metadata(*hash).is_some()
}

pub(crate) fn overlay(store: &Store, merkle: MerkleValues) {
    *store.overlay.write() = GenerationQueue::new(
        Arc::clone(store.progress.committed()),
        store.chain().blocks_per_file(),
    );
    let mut published = store.core.facts();
    published.merkle = merkle;
    published.generations = Arc::default();
    store.core.install(store.core.opened(published).unwrap());
}

/// A State over directly written rows, whose Merkle values supply its root without a header.
pub(crate) fn state(store: &Store) -> Result<BlockTrie<FlatStorage>, StoreError> {
    let hold = Hold::Work(store.head_lease());
    let mut facts = store.core.facts();
    // reason: directly written rows describe the head, so without a generation it has drained.
    if facts.generations.is_empty()
        && let Some((number, hash)) = facts.finalized
    {
        facts.held = HeldBlocks::new(&crate::block::Key { number, hash: hash.0 });
    }
    let published = Arc::new(store.core.opened(facts)?);
    BlockTrie::new(
        crate::state::FinalizedView {
            core: Arc::clone(&store.core),
            published: Arc::clone(&published),
            hold: Some(hold),
            at: published
                .published
                .finalized
                .map(|(number, hash)| crate::block::Key { number, hash: hash.0 }),
            root: published.published.merkle.root(),
            merkle: Some(published.published.merkle.clone()),
            code: None,
        },
        Arc::clone(store.chain()),
        Arc::clone(&store.nodes),
        Arc::clone(&store.runtimes),
        None,
    )
}

pub(crate) fn budget() -> Arc<shukuzo_core::memory::Budget> {
    Arc::new(shukuzo_core::memory::Budget::new(512 << 20_u32).unwrap())
}

/// A pool of `threads` threads.
fn pool_of(threads: usize) -> Arc<ThreadPool> {
    Arc::new(rayon::ThreadPoolBuilder::new().num_threads(threads).build().unwrap())
}

/// A state and a closing pool of one thread each for one store, the two threads a
/// two-descriptor store serves, so no other test's work runs on them.
pub(crate) fn pools() -> Pools {
    Pools { state: pool_of(1), closing: pool_of(1), sync: crate::sync::testing::observed }
}

/// The reader budget and directory lock of a fixture that creates only store files.
pub(crate) fn descriptors(path: &Path, limit: u32) -> Arc<file::Descriptors> {
    let (_, lock) = lock(path).unwrap();
    let pools = pools();
    let capacity = file::Capacity::new(share(limit, &pools), [&pools.state, &pools.closing]);
    file::Descriptors::new(capacity, Arc::new(lock))
}

/// The share beside the threads of `pools` that makes `limit` managed descriptors in all.
pub(crate) fn share(limit: u32, pools: &Pools) -> core::num::NonZeroU32 {
    let threads = pools.state.current_num_threads() + pools.closing.current_num_threads();
    core::num::NonZeroU32::new(limit - u32::try_from(threads).unwrap()).unwrap()
}

/// The descriptors of this process that name a file under `root`.
#[cfg(target_os = "linux")]
pub(crate) fn open_descriptors(root: &Path) -> usize {
    let mut open = 0;
    for entry in fs::read_dir("/proc/self/fd").unwrap() {
        let target = match fs::read_link(entry.unwrap().path()) {
            Ok(target) => target,
            // reason: a descriptor another test's thread closes leaves the listing before its
            // link is read.
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => continue,
            Err(error) => panic!("{error}"),
        };
        if target.starts_with(root) {
            open += 1;
        }
    }
    open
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
    Store::open(
        path,
        crate::chain::tests::chain_with_blocks_per_file(forks, blocks_per_file),
        Vec::new(),
        Some(pruning),
        Resources {
            hasher: crate::SeedableRandomState::fixed(),
            pools: pools(),
            budgets: Budgets { cache_bytes: 64 << 20_u32, open_files: OPEN_FILES },
        },
        None,
        &crate::testing::RANDOMNESS,
    )
    .unwrap()
}

/// Opens the store at `path` with `state` and `closing` pool threads and `open_files`
/// descriptors beside them.
fn open_sized(
    path: &Path,
    state: usize,
    closing: usize,
    open_files: core::num::NonZeroU32,
) -> Result<Arc<Store>, StoreError> {
    Store::open(
        path,
        chain(&[spec::small_genesis()]),
        Vec::new(),
        Some(Pruning::default()),
        Resources {
            hasher: crate::SeedableRandomState::fixed(),
            pools: Pools {
                state: pool_of(state),
                closing: pool_of(closing),
                sync: crate::sync::testing::observed,
            },
            budgets: Budgets { cache_bytes: 64 << 20_u32, open_files },
        },
        None,
        &crate::testing::RANDOMNESS,
    )
}

/// Each thread of the state and closing pools holds at most one managed descriptor at once,
/// so a store holds one for each of them beside its share.
#[test]
fn open_holds_a_descriptor_for_each_pool_thread_beside_the_share() {
    let directory = shukuzo_test_utils::directory::scratch();
    for (state, closing) in [(1_usize, 1_usize), (1, 3), (2, 4)] {
        let path = directory.path().join(format!("opened-{state}-{closing}"));
        let store = open_sized(&path, state, closing, core::num::NonZeroU32::MIN).unwrap();
        assert_eq!(store.core().readers.limit(), state + closing + 1);
    }
}

/// A dropped store releases its directory although another descriptor still refers to the
/// lock's open file, as a child process spawned meanwhile does until it executes.
#[test]
fn dropped_store_releases_its_directory() {
    let directory = shukuzo_test_utils::directory::scratch();
    let pool = pools().state;
    let refused = directory.path().join("aliased");
    let error = Store::open(
        &refused,
        chain(&[spec::small_genesis()]),
        Vec::new(),
        Some(Pruning::default()),
        Resources {
            hasher: crate::SeedableRandomState::fixed(),
            pools: Pools {
                state: Arc::clone(&pool),
                closing: pool,
                sync: crate::sync::testing::observed,
            },
            budgets: Budgets { cache_bytes: 64 << 20_u32, open_files: OPEN_FILES },
        },
        None,
        &crate::testing::RANDOMNESS,
    )
    .expect_err("aliased state and closing pool roles must be refused");
    assert_eq!(error.kind(), crate::ErrorKind::Request);
    assert!(matches!(error, StoreError::DuplicatePool), "{error:?}");
    assert!(!refused.exists(), "aliased pools must be refused before filesystem mutation");
    let store = open(directory.path(), &[spec::small_genesis()]);
    assert!(
        !Arc::ptr_eq(&store.pool, &store.closing_pool),
        "shared test resources must keep the state and closing roles distinct"
    );
    let inherited = store.core.lock_guard.0.try_clone().unwrap();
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
    let expected = store.availability(0..=1).unwrap();
    let (first, second) = std::thread::scope(|scope| {
        // reason: the guard lives inside the scope, so a timed-out reader is released by the
        // unwinding guard before the scope joins it.
        let guard = store.core.files.read();
        let (sent, received) = std::sync::mpsc::sync_channel(2);
        for _ in 0..2 {
            let (store, sent) = (&store, sent.clone());
            let _ = scope.spawn(move || sent.send(store.availability(0..=1)).unwrap());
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
        let _ = store.bootstrap(rows.iter().cloned().map(Ok), &finalized, None).unwrap();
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

#[test]
fn cache_misses_promote_bounded_hash_shared_nodes() {
    let (rows, finalized, forks) = bootstrap_rows();
    let directory = shukuzo_test_utils::directory::scratch();
    let store = Store::open(
        directory.path(),
        chain(&forks),
        Vec::new(),
        Some(Pruning::default()),
        Resources {
            hasher: crate::SeedableRandomState::fixed(),
            pools: Pools {
                state: pool_of(2),
                closing: pool_of(2),
                sync: crate::sync::testing::observed,
            },
            budgets: Budgets { cache_bytes: 64 << 20_u32, open_files: OPEN_FILES },
        },
        None,
        &crate::testing::RANDOMNESS,
    )
    .unwrap();
    {
        let _import_guard = store.import_lock().write();
        let _ = store.bootstrap(rows.iter().cloned().map(Ok), &finalized, None).unwrap();
    }
    assert_eq!(snapshot(&store.nodes).1, 0);
    let state = store.state().unwrap();
    let nodes = Nodes(&state);
    for Row { key, value: StorageBytes { hashed: _, bytes: value }, .. } in
        rows.iter().filter(|row| row.child.is_none())
    {
        assert_eq!(
            sp_trie::read_trie_value::<LayoutV1<BlakeTwo256>, _>(
                &nodes,
                &finalized.header().state_root,
                key,
                None,
                None,
            )
            .unwrap(),
            Some(value.clone())
        );
    }
    let (root, _) = state.storage_root(iter::empty(), StateVersion::V1);
    assert_eq!(root, finalized.header().state_root);
    let promoted = snapshot(&store.nodes);
    assert!(promoted.1 > 0 && promoted.1 <= 64 << 20_u32);
    assert!(store.nodes.get(&finalized.header().state_root).is_some());
    drop(state);
    assert!(promoted == snapshot(&store.nodes));
    let second_state = store.state().unwrap();
    let second_nodes = Nodes(&second_state);
    for Row { key, value: StorageBytes { hashed: _, bytes: value }, .. } in
        rows.iter().filter(|row| row.child.is_none())
    {
        assert_eq!(
            sp_trie::read_trie_value::<LayoutV1<BlakeTwo256>, _>(
                &second_nodes,
                &finalized.header().state_root,
                key,
                None,
                None,
            )
            .unwrap(),
            Some(value.clone()),
        );
    }
    assert!(promoted == snapshot(&store.nodes));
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
    let store = Store::open(
        directory.path(),
        slice_chain(),
        Vec::new(),
        Some(Pruning::default()),
        Resources {
            hasher: crate::SeedableRandomState::fixed(),
            pools: pools(),
            budgets: Budgets { cache_bytes: 64 << 20_u32, open_files: OPEN_FILES },
        },
        None,
        &crate::testing::RANDOMNESS,
    )
    .unwrap();
    let proven = {
        let _import_guard = store.import_lock().write();
        store.bootstrap(rows.iter().cloned().map(Ok), &finalized, None).unwrap()
    };
    assert_eq!(proven.blocks().len(), 1);
    assert_eq!(proven.blocks()[0].1.header(), header);
    assert_eq!(
        proven.merkle(proven.blocks()[0].1.header().number).unwrap().0.root(),
        header.state_root
    );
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
        Vec::new(),
        Some(Pruning::default()),
        Resources {
            hasher: crate::SeedableRandomState::fixed(),
            pools: pools(),
            budgets: Budgets { cache_bytes: 4 << 30_u32, open_files: OPEN_FILES },
        },
        None,
        &crate::testing::RANDOMNESS,
    )
    .unwrap();
    assert!(reopened.nodes.get(&header.state_root).is_none());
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
    crate::chain::Request::new(
        &shukuzo_test_support::slice::document(),
        &crate::chain::tests::executor(),
        core::num::NonZeroU32::new(4096),
    )
    .unwrap()
    .0
}

/// The changes of block `number` with one row of one byte.
fn byte_changes(number: u32) -> Arc<crate::changes::Changes> {
    Arc::new(
        crate::changes::Changes::new(
            number,
            StateVersion::V1,
            vec![(Vec::from(b"key"), Some(vec![1]))],
            Vec::new(),
            Vec::new(),
        )
        .unwrap(),
    )
}

#[test]
fn generation_releases_a_long_history_on_a_small_stack() {
    let changes: Vec<_> = (0..100_000).map(byte_changes).collect();
    let first = Arc::downgrade(&changes[0]);
    let generation = crate::generation::Generation::new(Arc::new(Event::new()));
    generation.append(&changes).unwrap();
    drop(changes);
    assert!(first.upgrade().is_some());
    rayon::ThreadPoolBuilder::new()
        .num_threads(1)
        .stack_size(256 << 10_u32)
        .build()
        .unwrap()
        .install(move || {
            let _ = generation.clear();
            drop(generation);
        });
    assert!(first.upgrade().is_none());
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
    let second = Header {
        number: blocks_per_file - 1,
        parent_hash: first.hash(),
        state_root: *sdk.root(),
        extrinsics_root: first.extrinsics_root,
        digest: sp_runtime::Digest::default(),
    };
    let hard_forks = forks_at([&first, &second]);

    let store = open_with_blocks_per_file(directory.path(), &hard_forks, blocks_per_file);
    let mut authority = store.chain().authority_set();
    let finalized = authority.advance(slice::from_ref(&first), None).unwrap().unwrap();
    let _ = {
        let _import_guard = store.import_lock().write();
        store.bootstrap(rows.into_iter(), &finalized, None)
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
    let _ = {
        let _import_guard = store.import_lock().write();
        store.commit(
            Candidate {
                changes: Unfinalized::new(
                    second.clone(),
                    changes,
                    vec![(Vec::from(child_a.storage_key()), child_changes)],
                    StateVersion::V1,
                    crate::Parents::seeded(crate::SeedableRandomState::fixed()),
                ),
                body: shukuzo_test_support::history::empty_body(),
                version: StateVersion::V0,
            },
            &second_finalized,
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
/// the same reader can read: the history execution worker reads the head, then the points of
/// the file boundaries below it, and ended the node where the head ran ahead of them.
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
    let second = Header {
        number: blocks_per_file - 1,
        parent_hash: first.hash(),
        state_root: *sdk.root(),
        extrinsics_root: first.extrinsics_root,
        digest: sp_runtime::Digest::default(),
    };
    let hard_forks = forks_at([&first, &second]);
    let store = open_with_blocks_per_file(directory.path(), &hard_forks, blocks_per_file);
    let mut authority = store.chain().authority_set();
    let finalized = authority.advance(slice::from_ref(&first), None).unwrap().unwrap();
    let _ = {
        let _import_guard = store.import_lock().write();
        store.bootstrap(rows.into_iter(), &finalized, None)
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
                Candidate {
                    changes: Unfinalized::new(
                        second.clone(),
                        changes,
                        Vec::new(),
                        StateVersion::V1,
                        crate::Parents::seeded(crate::SeedableRandomState::fixed()),
                    ),
                    body: shukuzo_test_support::history::empty_body(),
                    version: StateVersion::V0,
                },
                &second_finalized,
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
        let _ = committing.join().unwrap().unwrap();
    });
    let (head, hash) = store.head().unwrap();
    assert_eq!((head, hash), (second.number, second.hash()));
    assert_eq!(
        store.finalized(Some(&sp_runtime::generic::BlockId::Number(head))).unwrap().unwrap().hash(),
        hash
    );
}

#[test]
fn commit_refuses_unclosed_boundary() {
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
    let _ = commit_empty(&store, &states[1]).unwrap();
    assert_eq!(store.close().unwrap(), Some(9..=9));
    let (last, between) = states[2..].split_last().unwrap();
    for finalized in between {
        let _ = commit_empty(&store, finalized).unwrap();
        let closing = store.closing.lock();
        while store.drain(&closing, None).unwrap() {}
    }
    assert_eq!(store.boundary().unwrap(), Some(10..=31));
    let head = store.head();
    let refused = commit_empty(&store, last).err().unwrap();
    assert_eq!(refused.kind(), crate::ErrorKind::Request);
    assert!(
        matches!(refused, StoreError::InvalidBlock { hash } if hash == last.header().hash()),
        "{refused}"
    );
    assert_eq!(store.head(), head);
    assert_eq!(store.close().unwrap(), Some(10..=31));
    let _ = commit_empty(&store, last).unwrap();
    assert_eq!(store.close().unwrap(), Some(32..=63));
}

/// Commits the block `finalized` names, with no rows and no extrinsics.
fn commit_empty(store: &Store, finalized: &Finalized) -> Result<Proven, StoreError> {
    let block = Unfinalized::new(
        finalized.header().clone(),
        Vec::new(),
        Vec::new(),
        StateVersion::V1,
        crate::Parents::seeded(crate::SeedableRandomState::fixed()),
    );
    let _import_guard = store.import_lock.write();
    store.commit(
        Candidate {
            changes: block,
            body: parity_scale_codec::Encode::encode(&parity_scale_codec::Compact(0_u32)),
            version: StateVersion::V1,
        },
        finalized,
    )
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

/// Bootstraps a store from `count` main rows, and from as many rows of `child` when it is
/// given, and returns the number of child rows and the peak of live bytes.
fn measure_bootstrap(child: Option<&ChildInfo>, count: u32) -> (u32, usize) {
    const CACHE_BYTES: u64 = 1 << 20;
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
        Vec::new(),
        None,
        Resources {
            hasher: crate::SeedableRandomState::fixed(),
            pools: pools(),
            budgets: Budgets { cache_bytes: CACHE_BYTES, open_files: OPEN_FILES },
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
        let proven = store.bootstrap(rows, &finalized, None).unwrap();
        let entries = proven.first().0.elements().len();
        (proven, entries)
    });
    assert_eq!(proven.first().0.root(), root);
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
    let _import_guard = store.import_lock().write();
    store.bootstrap(rows, finalized, None)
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

#[test]
fn bootstrap_wrong_roots_roll_back() {
    for changed in [0, 2] {
        let directory = shukuzo_test_utils::directory::scratch();
        let (rows, finalized, forks) = bootstrap_rows();
        let store = open(directory.path(), &forks);
        let mut altered = rows.clone();
        altered[changed].value.bytes[0] ^= 1;
        let error = bootstrap_vec(&store, altered, &finalized).err().unwrap();
        assert_eq!(error.kind(), crate::ErrorKind::Source);
        if changed == 0 {
            assert!(
                matches!(error, StoreError::StateRootMismatch { block, found: _ } if block == finalized.header().number),
                "{error:?}"
            );
        } else {
            assert_has_wrong_child_root(&error);
        }
        assert_eq!(store.head(), None);
        let chain_read = store.core.db.begin_read().unwrap();
        assert!(chain_read.open_table(MERKLE).unwrap().is_empty().unwrap());
        drop(chain_read);
        let state_read = store.core.state.begin_read().unwrap();
        assert!(
            crate::state::flat::tests::facts(&state_read, crate::state::flat::MAIN).0.is_empty()
        );
        assert!(
            crate::state::flat::tests::facts(&state_read, crate::state::flat::CHILDREN)
                .0
                .is_empty()
        );
        assert!(
            state_read.open_table(crate::nodes::branches::BRANCHES).unwrap().is_empty().unwrap()
        );
        drop(state_read);
        let _ = bootstrap_vec(&store, rows, &finalized).unwrap();
        assert_eq!(store.head(), Some((finalized.header().number, finalized.hash())));
    }
}

struct Nodes<'state>(&'state BlockTrie<FlatStorage>);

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
            Vec::new(),
            Some(Pruning::default()),
            Resources {
                hasher: crate::SeedableRandomState::fixed(),
                pools: pools(),
                budgets: Budgets { cache_bytes: bytes, open_files: OPEN_FILES },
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
                let root = shukuzo_core::merkle::rebuild(&mut expected, &child_rows).unwrap();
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
            let root = shukuzo_core::merkle::rebuild(&mut expected, &rows).unwrap();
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
            crate::nodes::branches::tests::bootstrap(write, &merkle, &expected).unwrap();
            // reason: one root was pushed for each of the children above.
            for (child, root) in children.iter().zip(&child_roots) {
                crate::nodes::branches::tests::child(write, child.keyspace(), *root, &expected)
                    .unwrap();
            }
            (root, merkle)
        });
        let write = store.core.db.begin_write().unwrap();
        {
            let mut open = write.open_table(MERKLE).unwrap();
            for element in merkle.elements() {
                let StorageBytes { hashed, bytes: value } = element.value();
                let _ = open.insert(element.key(), StorageBytes { hashed, bytes: value }).unwrap();
            }
        }
        let _ = write.open_table(RESUME).unwrap().insert(0, (0, [0; 32])).unwrap();
        store.commit_flushed(write, store.core.facts()).unwrap();
        overlay(&store, merkle);

        for RawRow { key, value: StorageBytes { hashed: _, bytes: value } } in &rows {
            clear(&store.nodes);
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
            clear(&store.nodes);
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
        clear(&store.nodes);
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
        let mut child_rows = BTreeMap::<&ChildInfo, Vec<_>>::new();
        let merkle = {
            let mut state =
                crate::state::flat::Trie::open(write, &crate::state::flat::MAIN).unwrap();
            let mut children =
                crate::state::flat::Trie::open(write, &crate::state::flat::CHILDREN).unwrap();
            for Row { child, key, value: StorageBytes { hashed, bytes: value } } in rows {
                if let Some(child) = child {
                    child_rows.entry(child).or_insert(Vec::new()).push(RawRow {
                        key: key.clone(),
                        value: StorageBytes { hashed: *hashed, bytes: value.clone() },
                    });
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
            let (merkle, nodes) = crate::state::tests::merkle(&state).unwrap();
            crate::nodes::branches::tests::bootstrap(write, &merkle, &nodes).unwrap();
            merkle
        };
        for (child, mut group) in child_rows {
            group.sort_unstable_by(|left, right| left.key.cmp(&right.key));
            let mut nodes = MemoryDB::<BlakeTwo256>::default();
            let root = shukuzo_core::merkle::rebuild(&mut nodes, &group).unwrap();
            crate::nodes::branches::tests::child(write, child.keyspace(), root, &nodes).unwrap();
        }
        merkle
    });
    let write = store.core.db.begin_write().unwrap();
    {
        let mut open = write.open_table(MERKLE).unwrap();
        for element in merkle.elements() {
            let _ = open.insert(element.key(), element.value()).unwrap();
        }
    }
    let _ = write.open_table(RESUME).unwrap().insert(0, (0, [0; 32])).unwrap();
    store.commit_flushed(write, store.core.facts()).unwrap();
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
            let _ = store.bootstrap(rows.into_iter().map(Ok), &finalized, None).unwrap();
        }
        let expected = store.state().unwrap().merkle().unwrap().clone();
        let corrupt = &keys[usize::from(neighbour)][..32];
        let write = store.core.db.begin_write().unwrap();
        {
            let mut values = write.open_table(MERKLE).unwrap();
            let _ = values.insert(corrupt, StorageBytes::hashed(missing.as_bytes())).unwrap();
        }
        write.commit().unwrap();
        let state = store.state().unwrap();
        assert_eq!(state.merkle().unwrap(), &expected);
        assert_eq!(state.storage(&keys[0]).unwrap(), Some(vec![7; 64]));
        drop(state);
        drop(store);
        let error = Store::open(
            directory.path(),
            chain(&forks),
            Vec::new(),
            Some(Pruning::default()),
            Resources {
                hasher: crate::SeedableRandomState::fixed(),
                pools: pools(),
                budgets: Budgets { cache_bytes: 64 << 20_u32, open_files: OPEN_FILES },
            },
            None,
            &crate::testing::RANDOMNESS,
        )
        .expect_err("invalid persisted merkle values refuse startup");
        assert_eq!(error.kind(), crate::ErrorKind::Source);
        assert!(
            matches!(
                error,
                StoreError::InvalidMerkle(shukuzo_core::merkle::MerkleError::MissingNode)
            ),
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
fn capture_state(store: &Store, root: H256) -> BlockTrie<FlatStorage> {
    let published = store.core.published.load_full();
    BlockTrie::new(
        crate::state::FinalizedView {
            core: Arc::clone(&store.core),
            published: Arc::clone(&published),
            hold: None,
            at: published
                .published
                .finalized
                .map(|(number, hash)| crate::block::Key { number, hash: hash.0 }),
            root,
            merkle: Some(published.published.merkle.clone()),
            code: None,
        },
        Arc::clone(&store.chain),
        Arc::clone(&store.nodes),
        Arc::clone(&store.runtimes),
        None,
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
    let child_root = shukuzo_core::merkle::rebuild(&mut expected, &child_rows).unwrap();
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
    let root = shukuzo_core::merkle::rebuild(&mut expected, &top).unwrap();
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
    for threads in [1, 8] {
        for bytes in [1, 1 << 20_u32] {
            let directory = shukuzo_test_utils::directory::scratch();
            let store = Store::open(
                directory.path(),
                chain(&[spec::small_genesis()]),
                Vec::new(),
                Some(Pruning::default()),
                Resources {
                    hasher: crate::SeedableRandomState::fixed(),
                    pools: Pools {
                        state: pool_of(threads),
                        closing: pool_of(threads),
                        sync: crate::sync::testing::observed,
                    },
                    budgets: Budgets { cache_bytes: bytes, open_files: OPEN_FILES },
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
                    clear(&store.nodes);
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
                    let (normalized, _) =
                        crate::nodes::update::normalized(delta.clone(), Vec::new());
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
                        references: Vec::new(),
                        old: (old, Vec::new()),
                        taken: (Vec::new(), Vec::new()),
                        lost: Vec::new(),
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
                    clear(&store.nodes);
                    let state = capture_state(&store, root);
                    let mut independent = expected.clone();
                    let wanted =
                        match version {
                            StateVersion::V0 => sp_trie::child_delta_trie_root::<
                                LayoutV0<BlakeTwo256>,
                                _,
                                _,
                                _,
                                _,
                                _,
                                _,
                            >(
                                child.keyspace(),
                                &mut independent,
                                child_root,
                                delta.clone(),
                                None,
                                None,
                            ),
                            StateVersion::V1 => sp_trie::child_delta_trie_root::<
                                LayoutV1<BlakeTwo256>,
                                _,
                                _,
                                _,
                                _,
                                _,
                                _,
                            >(
                                child.keyspace(),
                                &mut independent,
                                child_root,
                                delta.clone(),
                                None,
                                None,
                            ),
                        }
                        .unwrap();
                    let (actual, empty, transaction) = state.child_storage_root(
                        &child,
                        delta.iter().map(|(key, value)| (key.as_slice(), value.as_deref())),
                        version,
                    );
                    assert_eq!(actual, wanted);
                    assert_eq!(empty, actual == EMPTY_TRIE_ROOT);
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
                                top_delta
                                    .iter()
                                    .map(|(key, value)| (key.as_slice(), value.as_deref())),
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
                assert_eq!(actual, EMPTY_TRIE_ROOT);
            }
            assert!(expected.get(&root, hash_db::EMPTY_PREFIX).is_some());
        }
    }
}

/// An open replays each block it holds above DRAINED, finalized or not, through exactly one
/// trie update over the block before it, and computes no other: the journals it derives
/// again are those blocks', and nothing else at open updates a root.
#[test]
fn open_computes_one_root_update_per_held_block() {
    let chain = Signed::new();
    let directory = shukuzo_test_utils::directory::scratch();
    let store = chain.open(directory.path(), None);
    let headers = held_chain(&chain, &store, 5);
    finalize(
        &store,
        &headers[..3].iter().collect::<Vec<_>>(),
        chain.justify(&headers[2]),
        Vec::new(),
    )
    .unwrap();
    assert!(store.core.published.load().published.drained() < headers[0].number);
    drop(store);
    let reopened = chain.reopen_pruned(directory.path(), Pruning { states: None, blocks: None });
    assert_eq!(reopened.root_updates(), 5, "3 finalized and 2 unfinalized held blocks");
}

#[test]
fn recovery_close_removes_replaced_segments_before_open_returns() {
    let mut chain = Signed::new();
    chain.blocks_per_file = 64;
    chain.headers[0].number = 63;
    let directory = shukuzo_test_utils::directory::scratch();
    let store = chain.open(directory.path(), None);
    store.close_all().unwrap();
    let headers = held_chain(&chain, &store, 64);
    finalize(&store, &headers.iter().collect::<Vec<_>>(), chain.justify(&headers[63]), Vec::new())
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
    assert_eq!(view::View::new(&store.core.state).unwrap().applied, 127);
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
    let headers = held_chain(&chain, &store, 3);
    finalize(&store, &headers.iter().collect::<Vec<_>>(), chain.justify(&headers[2]), Vec::new())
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
            Vec::new(),
            Some(Pruning::default()),
            Resources {
                hasher: crate::SeedableRandomState::fixed(),
                pools: pools(),
                budgets: Budgets { cache_bytes: 64 << 20, open_files: OPEN_FILES },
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
    use crate::finality::record::{
        BABE_EPOCH_CHANGES, BABE_EPOCH_CHANGES_VERSION, GRANDPA_AUTHORITY_SET,
    };

    let chain = Signed::new();
    for (removed, versioned) in
        [(GRANDPA_AUTHORITY_SET, None), (BABE_EPOCH_CHANGES, Some(BABE_EPOCH_CHANGES_VERSION))]
    {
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

#[test]
fn admission_refuses_a_retained_node_file_from_another_version_before_recovery() {
    refuse_node_file(false);
}

#[test]
fn admission_refuses_a_missing_retained_node_file_before_recovery() {
    refuse_node_file(true);
}

fn refuse_node_file(missing: bool) {
    let chain = Signed::new();
    let directory = shukuzo_test_utils::directory::scratch();
    let store = chain.open(directory.path(), Some(100));
    store.close_all().unwrap();
    let headers = held_chain(&chain, &store, 3);
    finalize(&store, &headers.iter().collect::<Vec<_>>(), chain.justify(&headers[2]), Vec::new())
        .unwrap();
    drain(&store);
    let node = crate::nodes::file::path(directory.path(), headers[0].number);
    let original = fs::read(&node).unwrap();
    assert!(original.ends_with(b"SZNODE02"));
    drop(store);

    if missing {
        fs::remove_file(node).unwrap();
    } else {
        let mut future = original;
        let version = future.len() - 1;
        future[version] = b'9';
        fs::write(node, future).unwrap();
    }
    refuse_before_recovery(directory.path(), &chain);
}

/// A node file named `name` of the drained generation's first block, holding that generation's
/// bytes as `mutate` leaves them, is refused with `expected` before recovery.
fn refuse_extra_node_file(
    name: fn(u32) -> String,
    mutate: fn(&mut [u8]),
    expected: fn(&StoreError) -> bool,
) {
    let chain = Signed::new();
    let directory = shukuzo_test_utils::directory::scratch();
    let store = chain.open(directory.path(), Some(100));
    store.close_all().unwrap();
    let headers = held_chain(&chain, &store, 3);
    finalize(&store, &headers.iter().collect::<Vec<_>>(), chain.justify(&headers[2]), Vec::new())
        .unwrap();
    drain(&store);
    let first = headers[0].number;
    let mut extra = fs::read(crate::nodes::file::path(directory.path(), first)).unwrap();
    drop(store);
    mutate(&mut extra);
    let nodes = directory.path().join(crate::nodes::file::DIRECTORY);
    fs::write(nodes.join(name(first)), extra).unwrap();

    let admitted = Store::admit_directory(directory.path(), 64 << 20);
    assert!(admitted.as_ref().is_err_and(expected), "{:?}", admitted.err());
    refuse_before_recovery(directory.path(), &chain);
}

/// Leaves a node file's bytes as its writer wrote them.
fn unchanged(_: &mut [u8]) {}

/// Gives a node file the trailer of a later version.
fn later_version(bytes: &mut [u8]) {
    let version = bytes.len() - 1;
    bytes[version] = b'9';
}

/// Whether `error` names an entry of the node directory as unexpected.
fn unexpected_node(error: &StoreError) -> bool {
    matches!(error, StoreError::UnexpectedEntry { name } if Path::new(name).parent().and_then(Path::file_name) == Some(crate::nodes::file::DIRECTORY.as_ref()))
}

#[test]
fn admission_refuses_a_current_node_file_inside_a_recorded_generation() {
    refuse_extra_node_file(|first| format!("{:010}", first + 1), unchanged, unexpected_node);
}

#[test]
fn admission_refuses_a_foreign_node_file_inside_a_recorded_generation() {
    refuse_extra_node_file(|first| format!("{:010}", first + 1), later_version, unexpected_node);
}

/// A name with the writers' temporary prefix that no writer makes is refused, not removed.
#[test]
fn admission_refuses_a_temporary_prefix_no_writer_names() {
    refuse_extra_node_file(
        |_| String::from(crate::nodes::file::TEMPORARY),
        unchanged,
        unexpected_node,
    );
}

#[test]
fn admission_refuses_another_spelling_of_a_node_file_name() {
    refuse_extra_node_file(|first| format!("{first}"), unchanged, unexpected_node);
}

#[test]
fn admission_refuses_a_packed_file_from_another_version_before_recovery() {
    let chain = Signed::new();
    let directory = shukuzo_test_utils::directory::scratch();
    let store = chain.open(directory.path(), Some(100));
    store.close_all().unwrap();
    let published = store.core.published.load_full();
    let named = published
        .published
        .catalogue
        .iter()
        .find_map(|((kind, _), kept)| {
            matches!(kind, Kind::Storage(Storage::Snapshot(_))).then(|| kept.record().file.name())
        })
        .unwrap();
    drop((published, store));
    let path = directory.path().join(named);
    let mut future = fs::read(&path).unwrap();
    let at = future.len() - 128;
    future[at..at + 8].copy_from_slice(b"SZPKD999");
    let crc_at = future.len() - 4;
    let crc = crc32c::crc32c(&future[at..crc_at]);
    future[crc_at..].copy_from_slice(&crc.to_le_bytes());
    fs::write(path, future).unwrap();

    refuse_before_recovery(directory.path(), &chain);
}

/// A packed file whose footer names another format, under a checksum the catalogue records, is
/// refused by its format alone.
#[test]
fn admission_refuses_a_packed_file_by_its_format_alone() {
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
            matches!(kind, Kind::Storage(Storage::Snapshot(_)))
                .then(|| ((kind.clone(), *from), kept.record().file))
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
            .insert((encoded.as_slice(), key.1), (named, range.as_slice(), crc, counts.as_slice()))
            .unwrap();
    }
    write.commit().unwrap();
    drop(db);

    assert!(matches!(
        Store::admit_directory(directory.path(), 64 << 20),
        Err(StoreError::MalformedFile { file: refused }) if refused == file
    ));
    refuse_before_recovery(directory.path(), &chain);
}

/// A format-3 store that lacks the replay markers' table is refused by that table's name before
/// recovery.
#[test]
fn admission_refuses_a_format_3_store_without_replay_markers() {
    let chain = Signed::new();
    let directory = shukuzo_test_utils::directory::scratch();
    let store = chain.open(directory.path(), Some(100));
    store.close_all().unwrap();
    drop(store);
    let db = Database::open(directory.path().join("store.redb")).unwrap();
    let write = db.begin_write().unwrap();
    assert!(
        write
            .delete_table(TableDefinition::<(Stored<Kind>, u32), [u8; HASH_LEN]>::new(
                REPLAY_FILES.name()
            ))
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
        "the store lacks replay_files, which its format names; keep it and sync or import into a new base path"
    );
    refuse_before_recovery(directory.path(), &chain);
}

/// A catalogue key naming an index of another version, or with a malformed version, is refused
/// before recovery, for a changes or a snapshot index, recorded or pending.
#[test]
fn admission_refuses_unknown_and_malformed_index_catalogue_revisions() {
    let index = Entry::Index(scale_info::Path {
        segments: vec![String::from("example"), String::from("AccountId")],
    });
    let files = TableDefinition::<
        (Stored<Kind>, u32),
        (File, Stored<Range>, u32, Stored<file::LogicalWrites>),
    >::new("files");
    let pending = TableDefinition::<
        (Stored<Kind>, u32),
        (File, Stored<Range>, u32, Stored<file::LogicalWrites>),
    >::new(PENDING.name());
    for (table, storage) in [
        (files, Storage::Changes(index.clone())),
        (files, Storage::Snapshot(index.clone())),
        (pending, Storage::Changes(index.clone())),
        (pending, Storage::Snapshot(index)),
    ] {
        let encoded = storage.encode();
        for suffix in [[file::INDEX_VERSION + 1].as_slice(), &[0xFF; 2]] {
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
                .open_table(table)
                .unwrap()
                .insert((kind.as_slice(), 4096), (file, range.as_slice(), crc, counts.as_slice()))
                .unwrap();
            write.commit().unwrap();
            drop(db);

            let refused = Store::admit_directory(directory.path(), 64 << 20).map(drop);
            // reason: a one-byte suffix records another index version; bytes that are not one
            // version do not decode.
            let expected = match suffix {
                [version] => matches!(
                    refused,
                    Err(StoreError::UnsupportedArtifactVersion {
                        artifact: crate::error::VersionedArtifact::IndexKind,
                        found: Some(found),
                        expected,
                    }) if found == u32::from(*version) && expected == u32::from(file::INDEX_VERSION)
                ),
                _ => matches!(refused, Err(StoreError::Decode(_))),
            };
            assert!(expected, "{} {storage:?} {suffix:?}: {refused:?}", table.name());
            refuse_before_recovery(directory.path(), &chain);
        }
    }
}

/// Old and current records can share the catalogue. Admission leaves the older ones intact,
/// while writable open drops only those derived records in one catalogue commit.
#[test]
fn writable_open_retires_old_index_records_in_all_catalogues() {
    let directory = shukuzo_test_utils::directory::scratch();
    let forks = [spec::small_genesis()];
    let store = open(directory.path(), &forks);
    let chain = store.chain().genesis_hash();
    let fixtures: Vec<serde_json::Value> =
        serde_json::from_str(include_str!("tests/index-v1.json")).unwrap();
    let logical = Entry::Index(scale_info::Path {
        segments: vec!["sp_core".into(), "crypto".into(), "AccountId32".into()],
    });
    let entry = store.core().interpretation.entry(import::Occurrence::Keys, &logical).unwrap();
    let current = Kind::Storage(Storage::Changes(entry));
    let current_record =
        close::tests::native_record(&store, &current, Range::Changes(5..=5), Vec::new());
    let foreign = Interpretation::new([(2, [63; 32])].into_iter()).unwrap();
    let entry = foreign.entry(import::Occurrence::Keys, &logical).unwrap();
    let retired = Kind::Storage(Storage::Changes(entry));
    let retired_record =
        close::tests::native_record(&store, &retired, Range::Changes(5..=5), Vec::new());
    let revision = store.revision();
    let code = {
        let published = store.core().published.load_full();
        published.published.finalized
    };
    drop(store);

    let db = Database::open(directory.path().join("store.redb")).unwrap();
    let write = db.begin_write().unwrap();
    let files = write.open_table(RAW_FILES).unwrap();
    let initial = files.len().unwrap();
    drop(files);
    let mut paths = Vec::new();
    let mut keys = Vec::new();
    for (ordinal, fixture) in fixtures.iter().enumerate() {
        assert_eq!(fixture["genesis"].as_str().unwrap(), hex::encode(chain.0));
        let key = hex::decode(fixture["key"].as_str().unwrap()).unwrap();
        let key = <(Stored<Kind>, u32) as redb::Value>::from_bytes(&key);
        assert_eq!(key.0.last(), Some(&1));
        let bytes = hex::decode(fixture["file"].as_str().unwrap()).unwrap();
        let record = hex::decode(fixture["record"].as_str().unwrap()).unwrap();
        let raw = catalogue_record(&record).unwrap();
        assert_eq!(raw.file.hash().0, sp_crypto_hashing::blake2_256(&bytes));
        let path = directory.path().join(raw.file.name());
        fs::write(&path, bytes).unwrap();
        paths.push(path);
        keys.push((key.0.to_vec(), key.1, raw.file.hash().0));
        if ordinal != 2 {
            let _ = write.open_table(RAW_FILES).unwrap().insert(key, record.as_slice()).unwrap();
        }
        if ordinal != 0 {
            let _ = write.open_table(RAW_PENDING).unwrap().insert(key, record.as_slice()).unwrap();
        }
        let _ = write.open_table(RAW_REPLAY_FILES).unwrap().insert(key, raw.file.hash().0).unwrap();
    }
    let _ = write.open_table(FILES).unwrap().insert((current.clone(), 5), &current_record).unwrap();
    let _ = write.open_table(FILES).unwrap().insert((retired.clone(), 5), &retired_record).unwrap();
    let _ =
        write.open_table(PENDING).unwrap().insert((retired.clone(), 5), &retired_record).unwrap();
    let _ = write
        .open_table(REPLAY_FILES)
        .unwrap()
        .insert((retired.clone(), 5), retired_record.file.hash().0)
        .unwrap();
    write.commit().unwrap();
    drop(db);
    let _ = Store::admit_directory(directory.path(), 64 << 20).unwrap();
    assert!(paths.iter().all(|path| path.exists()));

    let store = open(directory.path(), &forks);
    assert_eq!(store.revision(), revision + 1);
    let read = store.core().db.begin_read().unwrap();
    assert_eq!(read.open_table(RAW_FILES).unwrap().len().unwrap(), initial + 1);
    let _ = read.open_table(FILES).unwrap().get((current, 5)).unwrap().unwrap();
    assert!(read.open_table(FILES).unwrap().get((retired.clone(), 5)).unwrap().is_none());
    assert!(read.open_table(PENDING).unwrap().get((retired.clone(), 5)).unwrap().is_none());
    assert!(read.open_table(REPLAY_FILES).unwrap().get((retired, 5)).unwrap().is_none());
    for (key, first, _) in &keys {
        let key = (key.as_slice(), *first);
        assert!(read.open_table(RAW_FILES).unwrap().get(key).unwrap().is_none());
        assert!(read.open_table(RAW_PENDING).unwrap().get(key).unwrap().is_none());
        assert!(read.open_table(RAW_REPLAY_FILES).unwrap().get(key).unwrap().is_none());
    }
    assert_eq!(store.core().published.load().published.finalized, code);
    drop((read, store));
    let store = open(directory.path(), &forks);
    assert_eq!(store.revision(), revision + 1);
}

/// Admission reads no file an old index record names, since the writable open retires the record
/// before anything reads it: a missing or a damaged file of one stops nothing, and leaves with it.
#[test]
fn admission_reads_no_file_of_an_old_index_record() {
    let directory = shukuzo_test_utils::directory::scratch();
    let forks = [spec::small_genesis()];
    let store = open(directory.path(), &forks);
    let revision = store.revision();
    drop(store);
    let fixtures: Vec<serde_json::Value> =
        serde_json::from_str(include_str!("tests/index-v1.json")).unwrap();
    let db = Database::open(directory.path().join("store.redb")).unwrap();
    let write = db.begin_write().unwrap();
    let mut keys = Vec::new();
    let mut damaged = Vec::new();
    for (ordinal, fixture) in fixtures.iter().enumerate() {
        let key = hex::decode(fixture["key"].as_str().unwrap()).unwrap();
        let record = hex::decode(fixture["record"].as_str().unwrap()).unwrap();
        let path = directory.path().join(catalogue_record(&record).unwrap().file.name());
        // reason: the first record's file is missing, the others' are damaged.
        if ordinal != 0 {
            fs::write(&path, b"damaged").unwrap();
            damaged.push(path);
        }
        let stored = <(Stored<Kind>, u32) as redb::Value>::from_bytes(&key);
        let _ = write.open_table(RAW_FILES).unwrap().insert(stored, record.as_slice()).unwrap();
        keys.push(key);
    }
    write.commit().unwrap();
    drop(db);

    let _ = Store::admit_directory(directory.path(), 64 << 20).unwrap();
    let store = open(directory.path(), &forks);
    assert_eq!(store.revision(), revision + 1);
    let read = store.core().db.begin_read().unwrap();
    for key in &keys {
        let stored = <(Stored<Kind>, u32) as redb::Value>::from_bytes(key);
        assert!(read.open_table(RAW_FILES).unwrap().get(stored).unwrap().is_none());
    }
    assert!(damaged.iter().all(|path| !path.exists()));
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
        Vec::new(),
        Some(Pruning {
            states: core::num::NonZeroU32::new(80),
            blocks: core::num::NonZeroU32::new(80),
        }),
        Resources {
            hasher: crate::SeedableRandomState::fixed(),
            pools: pools(),
            budgets: Budgets { cache_bytes: 64 << 20, open_files: OPEN_FILES },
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
pub(crate) fn link_outside(named: &Path, outside: &Path) -> (PathBuf, Vec<u8>) {
    let target = outside.join(named.file_name().unwrap());
    let _ = fs::copy(named, &target).unwrap();
    fs::remove_file(named).unwrap();
    std::os::unix::fs::symlink(&target, named).unwrap();
    let bytes = fs::read(&target).unwrap();
    (target, bytes)
}

/// Confirms that the target still contains the test's bytes, then restores the regular name.
pub(crate) fn restore_link(named: &Path, target: &Path, bytes: &[u8]) {
    use std::io::Read as _;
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
    let headers = held_chain(&chain, &store, 3);
    finalize(&store, &headers.iter().collect::<Vec<_>>(), chain.justify(&headers[2]), Vec::new())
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
            matches!(kind, Kind::Storage(Storage::Snapshot(_))).then(|| kept.record().file)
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

#[test]
fn admission_refuses_a_linked_retained_node_file_by_its_open() {
    let chain = Signed::new();
    let directory = shukuzo_test_utils::directory::scratch();
    let store = chain.open(directory.path(), Some(100));
    store.close_all().unwrap();
    let headers = held_chain(&chain, &store, 3);
    finalize(&store, &headers.iter().collect::<Vec<_>>(), chain.justify(&headers[2]), Vec::new())
        .unwrap();
    drain(&store);
    let node = crate::nodes::file::path(directory.path(), headers[0].number);
    drop(store);
    let outside = shukuzo_test_utils::directory::scratch();
    let (target, bytes) = link_outside(&node, outside.path());

    let refused = Store::admit_directory(directory.path(), 64 << 20).map(drop);
    assert!(
        matches!(&refused, Err(StoreError::MistypedEntry { name }) if Path::new(name) == node),
        "{refused:?}"
    );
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
fn admission_refuses_a_linked_nodes_directory() {
    let chain = Signed::new();
    let directory = shukuzo_test_utils::directory::scratch();
    let store = chain.open(directory.path(), Some(100));
    store.close_all().unwrap();
    drop(store);
    let outside = shukuzo_test_utils::directory::scratch();
    let sentinel = outside.path().join("sentinel");
    fs::write(&sentinel, b"unchanged").unwrap();
    let nodes = directory.path().join(crate::nodes::file::DIRECTORY);
    fs::remove_dir_all(&nodes).unwrap();
    std::os::unix::fs::symlink(outside.path(), &nodes).unwrap();

    assert!(matches!(
        Store::admit_directory(directory.path(), 64 << 20),
        Err(StoreError::Open(ref error)) if error.kind() == std::io::ErrorKind::NotADirectory
    ));
    refuse_before_recovery(directory.path(), &chain);
    assert_eq!(fs::read(&sentinel).unwrap(), b"unchanged");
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
    matches!(error, StoreError::Open(source) if source.raw_os_error() == Some(rustix::io::Errno::NOTDIR.raw_os_error()))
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
        matches!(to_create, Err(StoreError::Create(ref error)) if error.kind() == std::io::ErrorKind::AlreadyExists),
        "{to_create:?}"
    );
    let existing = Store::open_existing(
        &file,
        chain(&[spec::small_genesis()]),
        Vec::new(),
        Resources {
            pools: pools(),
            budgets: Budgets { cache_bytes: 64 << 20, open_files: OPEN_FILES },
            hasher: crate::SeedableRandomState::fixed(),
        },
    )
    .map(drop);
    assert!(existing.as_ref().is_err_and(not_a_directory), "{existing:?}");
    let created = Store::open(
        &file,
        chain(&[spec::small_genesis()]),
        Vec::new(),
        None,
        Resources {
            hasher: crate::SeedableRandomState::fixed(),
            pools: pools(),
            budgets: Budgets { cache_bytes: 64 << 20, open_files: OPEN_FILES },
        },
        None,
        &crate::testing::RANDOMNESS,
    );
    assert!(
        matches!(created, Err(StoreError::Create(ref error)) if error.kind() == std::io::ErrorKind::AlreadyExists),
        "{:?}",
        created.as_ref().err()
    );
    assert_eq!(fs::read(&file).unwrap(), b"not a directory");
}

/// In a directory holding no store, a file at a name the store owns is refused as no directory
/// before admission looks through it, as in an existing store.
#[test]
fn an_unfinished_root_refuses_an_owned_name_that_is_not_a_directory() {
    for name in ["pending", crate::nodes::file::DIRECTORY] {
        let directory = shukuzo_test_utils::directory::scratch();
        let root = directory.path().join("store");
        fs::create_dir(&root).unwrap();
        fs::write(root.join(name), b"file").unwrap();
        let refused = Store::admit_directory(&root, 64 << 20).map(drop);
        assert!(refused.as_ref().is_err_and(not_a_directory), "{name}: {refused:?}");
        assert_eq!(fs::read(root.join(name)).unwrap(), b"file");
    }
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
    for name in [crate::nodes::file::DIRECTORY, "pending", "executions"] {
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
            let refusals = [
                Store::admit_directory(directory.path(), 64 << 20).map(drop),
                open_existing_of(directory.path(), &chain).map(drop),
            ];
            for refused in refusals {
                assert!(
                    matches!(
                        refused,
                        Err(StoreError::Open(ref error))
                            if error.raw_os_error() == Some(rustix::io::Errno::NOTDIR.raw_os_error())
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

/// Every name under `directory` with its bytes, or a link's target, in name order; links are not
/// followed.
fn tree(directory: &Path) -> Vec<(PathBuf, Vec<u8>)> {
    let mut names: Vec<_> =
        fs::read_dir(directory).unwrap().map(|entry| entry.unwrap().path()).collect();
    names.sort_unstable();
    let mut held = Vec::new();
    for name in names {
        let kind = fs::symlink_metadata(&name).unwrap().file_type();
        if kind.is_dir() {
            held.push((name.clone(), Vec::new()));
            held.extend(tree(&name));
        } else if kind.is_symlink() {
            held.push((
                name.clone(),
                fs::read_link(&name).unwrap().into_os_string().into_encoded_bytes(),
            ));
        } else {
            let bytes = fs::read(&name).unwrap();
            held.push((name, bytes));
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
fn admission_refuses_a_future_flat_row_layout() {
    let chain = Signed::new();
    let directory = shukuzo_test_utils::directory::scratch();
    drop(chain.open(directory.path(), Some(100)));
    let db = Database::open(directory.path().join("state.redb")).unwrap();
    let write = db.begin_write().unwrap();
    let versions = TableDefinition::<u8, u32>::new("state_metadata");
    let _ = write.open_table(versions).unwrap().insert(1, 99).unwrap();
    write.commit().unwrap();
    drop(db);
    refuse_before_recovery(directory.path(), &chain);
}

#[test]
fn admission_refuses_a_future_flat_row_derivation_revision() {
    refuse_flat_revision(Some(99));
}

#[test]
fn admission_refuses_an_earlier_flat_row_derivation_revision() {
    refuse_flat_revision(Some(crate::state::flat::VERSION - 1));
}

#[test]
fn admission_refuses_a_store_without_a_flat_row_derivation_revision() {
    refuse_flat_revision(None);
}

/// Records `revision` as the flat rows' derivation revision, or none, and checks admission
/// refuses it by name before recovery.
fn refuse_flat_revision(revision: Option<u32>) {
    let chain = Signed::new();
    let directory = shukuzo_test_utils::directory::scratch();
    drop(chain.open(directory.path(), Some(100)));
    let db = Database::open(directory.path().join("store.redb")).unwrap();
    let write = db.begin_write().unwrap();
    {
        let mut metadata = write.open_table(METADATA).unwrap();
        match revision {
            Some(revision) => drop(metadata.insert(14, revision).unwrap()),
            None => assert!(metadata.remove(14).unwrap().is_some()),
        }
    }
    write.commit().unwrap();
    drop(db);
    let refused = Store::admit_directory(directory.path(), 64 << 20).map(drop);
    assert!(
        matches!(refused, Err(StoreError::UnsupportedFlatRevision { found }) if found == revision),
        "{refused:?}"
    );
    refuse_before_recovery(directory.path(), &chain);
}

#[test]
fn admission_refuses_malformed_flat_rows_with_a_store_error() {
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
    let path = directory.path();
    let before = ["store.redb", "state.redb"].map(|name| fs::read(path.join(name)).unwrap());
    let read = open_existing_of(path, &chain)
        .and_then(|store| store.value(&chain.headers[0].hash(), key).map(drop));
    assert!(matches!(read, Err(StoreError::MalformedRecord)), "{read:?}");
    assert_eq!(["store.redb", "state.redb"].map(|name| fs::read(path.join(name)).unwrap()), before);
}

#[test]
fn admission_refuses_a_future_runtime_table_family() {
    let refused = refuse_table_family("runtimes/99");
    assert!(
        matches!(refused, StoreError::UnsupportedDerivedTable { ref name } if name == "runtimes/99")
    );
}

#[test]
fn admission_refuses_an_unrecognized_versioned_table_family() {
    let refused = refuse_table_family("unfamiliar/1");
    assert!(matches!(refused, StoreError::UnexpectedEntry { ref name } if name == "unfamiliar/1"));
}

/// A table neither database's format declares is refused before recovery, whatever its name.
#[test]
fn admission_refuses_an_undeclared_table_in_either_database() {
    for file in ["store.redb", "state.redb"] {
        let chain = Signed::new();
        let directory = shukuzo_test_utils::directory::scratch();
        drop(chain.open(directory.path(), Some(100)));
        let db = Database::open(directory.path().join(file)).unwrap();
        let write = db.begin_write().unwrap();
        let undeclared = TableDefinition::<u32, u32>::new("unfamiliar");
        let _ = write.open_table(undeclared).unwrap().insert(1, 1).unwrap();
        write.commit().unwrap();
        drop(db);
        let refused = Store::admit_directory(directory.path(), 64 << 20).map(drop);
        assert!(
            matches!(refused, Err(StoreError::UnexpectedEntry { ref name }) if name == "unfamiliar"),
            "{file}: {refused:?}"
        );
        refuse_before_recovery(directory.path(), &chain);
    }
}

#[test]
fn admission_refuses_an_earlier_table_family() {
    let refused = refuse_table_family("code/0");
    assert!(
        matches!(refused, StoreError::UnsupportedDerivedTable { ref name } if name == "code/0")
    );
}

/// Each database's format declares each of its tables once, so the inventory of a database is
/// the set of the names it declares.
#[test]
fn each_format_declares_each_table_once() -> Result<(), String> {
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
    let chain = &mut BTreeSet::new();
    chain_tables!(chain, declared);
    let state = &mut BTreeSet::new();
    state_tables!(state, declared);
    Ok(())
}

/// A multimap named like a derived family is not that family: it is an entry the format does not
/// declare.
#[test]
fn admission_refuses_a_family_named_multimap_as_undeclared() {
    let chain = Signed::new();
    let directory = shukuzo_test_utils::directory::scratch();
    drop(chain.open(directory.path(), Some(100)));
    let db = Database::open(directory.path().join("store.redb")).unwrap();
    let write = db.begin_write().unwrap();
    let _ = write
        .open_multimap_table(redb::MultimapTableDefinition::<u32, u32>::new("code/0"))
        .unwrap()
        .insert(0, 0)
        .unwrap();
    write.commit().unwrap();
    drop(db);
    let refused = Store::admit_directory(directory.path(), 64 << 20).map(drop);
    assert!(
        matches!(refused, Err(StoreError::UnexpectedEntry { ref name }) if name == "code/0"),
        "{refused:?}"
    );
    refuse_before_recovery(directory.path(), &chain);
}

/// A family the state database declares, held by the chain database, is not that family there.
#[test]
fn admission_refuses_the_other_databases_family_as_undeclared() {
    let refused = refuse_table_family(crate::nodes::branches::BRANCHES.name());
    assert!(
        matches!(refused, StoreError::UnexpectedEntry { ref name } if name == crate::nodes::branches::BRANCHES.name()),
        "{refused:?}"
    );
}

/// A family name with something other than a number after it names no version of the family.
#[test]
fn admission_refuses_a_family_name_without_a_version_as_undeclared() {
    let refused = refuse_table_family("code/x");
    assert!(
        matches!(refused, StoreError::UnexpectedEntry { ref name } if name == "code/x"),
        "{refused:?}"
    );
}

/// A database lacking a table its format names is refused by that table's name, its version
/// table and the state identity table included.
#[test]
fn admission_names_a_missing_version_or_identity_table() {
    for (file, missing) in [
        ("store.redb", METADATA.name()),
        (view::FILE, view::METADATA.name()),
        (view::FILE, STORE_ID.name()),
    ] {
        let chain = Signed::new();
        let directory = shukuzo_test_utils::directory::scratch();
        drop(chain.open(directory.path(), Some(100)));
        let db = Database::open(directory.path().join(file)).unwrap();
        let write = db.begin_write().unwrap();
        assert!(write.delete_table(TableDefinition::<u8, u8>::new(missing)).unwrap());
        write.commit().unwrap();
        drop(db);
        let refused = Store::admit_directory(directory.path(), 64 << 20).map(drop);
        assert!(
            matches!(refused, Err(StoreError::MissingEntry { ref name }) if name == missing),
            "{file} {missing}: {refused:?}"
        );
        refuse_before_recovery(directory.path(), &chain);
    }
}

/// A multimap at the name of a table the format declares is that entry, not the table.
#[test]
fn admission_refuses_a_multimap_at_a_required_table() {
    let chain = Signed::new();
    let directory = shukuzo_test_utils::directory::scratch();
    drop(chain.open(directory.path(), Some(100)));
    let db = Database::open(directory.path().join("store.redb")).unwrap();
    let write = db.begin_write().unwrap();
    assert!(write.delete_table(TableDefinition::<u8, u8>::new("aux")).unwrap());
    let _ = write
        .open_multimap_table(redb::MultimapTableDefinition::<u32, u32>::new("aux"))
        .unwrap()
        .insert(0, 0)
        .unwrap();
    write.commit().unwrap();
    drop(db);
    let refused = Store::admit_directory(directory.path(), 64 << 20).map(drop);
    assert!(
        matches!(refused, Err(StoreError::MistypedEntry { ref name }) if name == "aux"),
        "{refused:?}"
    );
    refuse_before_recovery(directory.path(), &chain);
}

/// A family name whose version is spelled with a leading zero is no version of the family.
#[test]
fn admission_refuses_a_noncanonical_family_version_as_undeclared() {
    let refused = refuse_table_family("code/01");
    assert!(
        matches!(refused, StoreError::UnexpectedEntry { ref name } if name == "code/01"),
        "{refused:?}"
    );
}

/// A replay key naming an index of another version is refused by that version, as a catalogue
/// key is.
#[test]
fn admission_refuses_a_replay_key_of_another_index_version() {
    let index = Storage::Changes(Entry::Index(scale_info::Path {
        segments: vec![String::from("example"), String::from("AccountId")],
    }))
    .encode();
    for version in [0, file::INDEX_VERSION + 1] {
        let chain = Signed::new();
        let directory = shukuzo_test_utils::directory::scratch();
        let path = directory.path();
        drop(chain.open(path, Some(100)));
        let kind = [index.as_slice(), &[version]].concat();
        let db = Database::open(path.join("store.redb")).unwrap();
        let write = db.begin_write().unwrap();
        let _ = write
            .open_table(TableDefinition::<(Stored<Kind>, u32), [u8; HASH_LEN]>::new(
                REPLAY_FILES.name(),
            ))
            .unwrap()
            .insert((kind.as_slice(), 4096), [0; HASH_LEN])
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
                matches!(
                    refused,
                    Err(StoreError::UnsupportedArtifactVersion {
                        artifact: crate::error::VersionedArtifact::IndexKind,
                        found: Some(found),
                        expected,
                    }) if found == u32::from(version) && expected == u32::from(file::INDEX_VERSION)
                ),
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
    drop(open_existing_of(directory.path(), &chain).unwrap());
    assert!(!pending.exists());
}

/// A required node file that is a socket, which does not open as a file, is reported as that
/// name with another type.
#[test]
fn admission_refuses_a_required_node_socket_by_its_type() {
    let chain = Signed::new();
    let directory = shukuzo_test_utils::directory::scratch();
    let store = chain.open(directory.path(), Some(100));
    store.close_all().unwrap();
    let headers = held_chain(&chain, &store, 3);
    finalize(&store, &headers.iter().collect::<Vec<_>>(), chain.justify(&headers[2]), Vec::new())
        .unwrap();
    drain(&store);
    let node = crate::nodes::file::path(directory.path(), headers[0].number);
    drop(store);
    fs::remove_file(&node).unwrap();
    // reason: a socket's address holds at most 104 bytes of path on macOS, which a node file's path
    // under the temporary directory exceeds; the socket is bound at a short path and linked in.
    let short = tempfile::Builder::new().prefix("s").tempdir().unwrap();
    let bound = short.path().join("s");
    let _socket = std::os::unix::net::UnixListener::bind(&bound).unwrap();
    fs::hard_link(&bound, &node).unwrap();
    let refused = Store::admit_directory(directory.path(), 64 << 20).map(drop);
    assert!(
        matches!(&refused, Err(StoreError::MistypedEntry { name }) if Path::new(name) == node),
        "{refused:?}"
    );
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
fn admission_refuses_a_derivation_queue() {
    let refused = refuse_table_family("rebuild");
    assert!(matches!(refused, StoreError::UnexpectedEntry { ref name } if name == "rebuild"));
}

/// Adds a table named `name` to a closed store's chain database, checks the open refuses it
/// before recovery, and returns admission's refusal.
fn refuse_table_family(name: &str) -> StoreError {
    let chain = Signed::new();
    let directory = shukuzo_test_utils::directory::scratch();
    drop(chain.open(directory.path(), Some(100)));
    let db = Database::open(directory.path().join("store.redb")).unwrap();
    let write = db.begin_write().unwrap();
    let family = TableDefinition::<[u8; 32], &[u8]>::new(name);
    let _ = write.open_table(family).unwrap().insert([1; 32], b"record".as_slice()).unwrap();
    write.commit().unwrap();
    drop(db);
    let refused = Store::admit_directory(directory.path(), 64 << 20).map(drop).unwrap_err();
    refuse_before_recovery(directory.path(), &chain);
    refused
}

/// Every derived table family this binary writes is required: a store lacking one is refused
/// before recovery.
#[test]
fn admission_requires_every_current_table_family() {
    for (file, family) in [
        ("store.redb", code::history::IDENTITIES.name()),
        ("store.redb", <HeapPages as code::history::Family>::TABLE.name()),
        ("store.redb", runtime::PREPARED.name()),
        ("store.redb", runtime::METADATA_IDENTITIES.name()),
        ("state.redb", crate::nodes::branches::BRANCHES.name()),
    ] {
        let chain = Signed::new();
        let directory = shukuzo_test_utils::directory::scratch();
        drop(chain.open(directory.path(), Some(100)));
        let db = Database::open(directory.path().join(file)).unwrap();
        let write = db.begin_write().unwrap();
        assert!(
            write.delete_table(TableDefinition::<&[u8], &[u8]>::new(family)).unwrap(),
            "{family}"
        );
        write.commit().unwrap();
        drop(db);
        let refused = Store::admit_directory(directory.path(), 64 << 20).map(drop);
        assert!(
            matches!(refused, Err(StoreError::MissingEntry { ref name }) if name == family),
            "{family}: {refused:?}"
        );
        refuse_before_recovery(directory.path(), &chain);
    }
}

#[test]
fn admission_requires_the_live_counts_table() {
    let chain = Signed::new();
    let directory = shukuzo_test_utils::directory::scratch();
    drop(chain.open(directory.path(), Some(100)));
    let db = Database::open(directory.path().join("state.redb")).unwrap();
    let write = db.begin_write().unwrap();
    assert!(write.delete_table(counts::LIVE).unwrap());
    write.commit().unwrap();
    drop(db);
    refuse_before_recovery(directory.path(), &chain);
}

#[test]
fn admission_refuses_an_unknown_catalogue_range_without_unwinding() {
    refuse_catalogue_range(true);
}

#[test]
fn admission_refuses_trailing_catalogue_range_bytes() {
    refuse_catalogue_range(false);
}

fn refuse_catalogue_range(unknown: bool) {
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

#[test]
fn admission_refuses_an_unknown_replay_file_kind_without_unwinding() {
    let chain = Signed::new();
    let directory = shukuzo_test_utils::directory::scratch();
    let store = chain.open(directory.path(), Some(100));
    store.close_all().unwrap();
    drop(store);
    let db = Database::open(directory.path().join("store.redb")).unwrap();
    let raw = TableDefinition::<(Stored<Kind>, u32), [u8; HASH_LEN]>::new(REPLAY_FILES.name());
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

#[test]
fn admission_refuses_a_multimap_table_in_either_database() {
    for file in ["store.redb", view::FILE] {
        let chain = Signed::new();
        let directory = shukuzo_test_utils::directory::scratch();
        let store = chain.open(directory.path(), Some(100));
        store.close_all().unwrap();
        drop(store);
        let db = Database::open(directory.path().join(file)).unwrap();
        let write = db.begin_write().unwrap();
        let _ = write
            .open_multimap_table(redb::MultimapTableDefinition::<u32, u32>::new("unfamiliar"))
            .unwrap()
            .insert(0, 0)
            .unwrap();
        write.commit().unwrap();
        drop(db);

        assert!(
            matches!(
                Store::admit_directory(directory.path(), 64 << 20),
                Err(StoreError::UnexpectedEntry { ref name }) if name == "unfamiliar"
            ),
            "{file}"
        );
        refuse_before_recovery(directory.path(), &chain);
    }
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
            Vec::new(),
            pruning::Request::from(&requested),
            Resources {
                hasher: crate::SeedableRandomState::fixed(),
                pools: pools(),
                budgets: Budgets { cache_bytes: 64 << 20, open_files: OPEN_FILES },
            },
            None,
            &crate::testing::RANDOMNESS,
        )
        .and_then(Accepted::open);
    assert!(
        matches!(
            opened,
            Err(StoreError::Create(ref error)) if error.kind() == std::io::ErrorKind::AlreadyExists
        ),
        "{:?}",
        opened.as_ref().err()
    );
    assert_eq!(open_existing_of(&path, &chain).unwrap().pruning(), &kept);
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
            Vec::new(),
            pruning::Request::from(pruning),
            Resources {
                hasher: crate::SeedableRandomState::fixed(),
                pools: pools(),
                budgets: Budgets { cache_bytes: 64 << 20, open_files: OPEN_FILES },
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

/// An open states recovery before it loads a store an earlier run kept, and nothing for a store
/// it creates.
#[test]
fn reopen_states_its_recovery() {
    let chain = Signed::new();
    let directory = shukuzo_test_utils::directory::scratch();
    let path = directory.path().join("store");
    let requested =
        Pruning { states: core::num::NonZeroU32::new(8), blocks: core::num::NonZeroU32::new(8) };
    let (created, stated) = opened_stating(&path, chain.chain(), &requested);
    assert_eq!(stated, Vec::<Settling>::new());
    drop(created);
    let (_reopened, stated) = opened_stating(&path, chain.chain(), &requested);
    assert_eq!(stated, [Settling::Recovering]);
}

/// Every derived row the store holds and every derived file it records, by table.
pub(crate) fn derived(store: &Store) -> BTreeMap<String, Vec<String>> {
    let read = store.core().db.begin_read().unwrap();
    let mut derived = BTreeMap::new();
    let rows = read.open_table(runtime::PREPARED).unwrap();
    let rows = rows.iter().unwrap().map(|row| {
        let (key, value) = row.unwrap();
        format!("{:?} {:?}", key.value(), value.value())
    });
    let _ = derived.insert(runtime::PREPARED.name().to_owned(), rows.collect());
    let stated = store.core().state.begin_read().unwrap();
    let rows = stated.open_table(crate::nodes::branches::BRANCHES).unwrap();
    let rows = rows.iter().unwrap().map(|row| {
        let (key, value) = row.unwrap();
        format!("{:?} {:?}", key.value(), value.value())
    });
    let _ = derived.insert(crate::nodes::branches::BRANCHES.name().to_owned(), rows.collect());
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
        if kind.derived().is_some() {
            Some(format!("{kind:?} {from} {:?}", record.value()))
        } else {
            None
        }
    });
    let _ = derived.insert(FILES.name().to_owned(), files.collect());
    derived
}

/// Opens the existing store at `directory` over the chain of `signed`.
fn open_existing_of(directory: &Path, signed: &Signed) -> Result<Arc<Store>, StoreError> {
    Store::open_existing(
        directory,
        signed.chain(),
        Vec::new(),
        Resources {
            pools: pools(),
            budgets: Budgets { cache_bytes: 64 << 20_u32, open_files: OPEN_FILES },
            hasher: crate::SeedableRandomState::fixed(),
        },
    )
}

/// Opens `table`, the files table, for writing and advances the files generation in the same
/// transaction.
pub(crate) fn advance<'write, K: redb::Key + 'static, V: redb::Value + 'static>(
    write: &'write WriteTransaction,
    table: TableDefinition<'_, K, V>,
) -> Result<Table<'write, K, V>, StoreError> {
    files_changed(&mut write.open_table(METADATA)?, &mut write.open_table(CATALOGUE_REVISION)?)?;
    Ok(write.open_table(table)?)
}

/// The store's work pool.
pub(crate) const fn pool(store: &Store) -> &Arc<ThreadPool> {
    &store.pool
}

/// The small genesis whose authority is the signed fixtures' key, so a test can justify the blocks
/// it finalizes over it.
pub(crate) fn keyed_genesis()
-> sc_consensus_grandpa::AuthoritySetHardFork<shukuzo_core::block::Block> {
    sc_consensus_grandpa::AuthoritySetHardFork {
        authorities: vec![(Signed::new().key.public(), 1)],
        ..spec::small_genesis()
    }
}

/// A store over [`keyed_genesis`] with its genesis imported as the state import does and the
/// blocks through `last` finalized, so a range recorded through `last` names finalized headers.
pub(crate) fn keyed_through(path: &Path, last: u32) -> Arc<Store> {
    let forks = [keyed_genesis()];
    let store = open(path, &forks);
    let (_, storage) = crate::chain::Request::new(
        &spec::small(&forks),
        &crate::chain::tests::executor(),
        core::num::NonZeroU32::new(32),
    )
    .unwrap();
    let genesis = store.chain().genesis().clone();
    let finalized =
        store.authority_set().advance(slice::from_ref(&genesis), None).unwrap().unwrap();
    {
        let _import = store.import_lock().write();
        let _ = store
            .bootstrap(crate::genesis::rows(storage, StateVersion::V1).map(Ok), &finalized, None)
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
        justification: sp_consensus_grandpa::GrandpaJustification::decode_all(
            &mut chain.justify(header).as_slice(),
        )
        .unwrap(),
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
