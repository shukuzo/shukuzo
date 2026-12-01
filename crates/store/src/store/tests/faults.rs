mod recorded;

use core::num::NonZeroU32;
use core::sync::atomic::{AtomicBool, Ordering};
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::ffi::OsString;
use std::fs;
use std::os::unix::fs::{DirEntryExt as _, FileExt as _, MetadataExt as _};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use parking_lot::Mutex;
use rayon::ThreadPoolBuilder;
use redb::{ReadableDatabase as _, ReadableTable as _};
use sc_client_api::backend::{Backend as _, BlockImportOperation as _, NewBlockState};
use shukuzo_core::merkle::Entry;
use sp_blockchain::HeaderBackend as _;

use crate::chain::tests::chain;
use crate::file::{self, Kind};
use crate::pruning::Pruning;
use crate::store::FILES;
use crate::store::tests::finalization::snapshot;
use crate::store::tests::recovery::Recovery;
use crate::sync::testing::{Observer, Observing};
use crate::{ErrorKind, File, Store, StoreError};

/// SplitMix64, the seeded source of every fault choice.
#[derive(Debug, Clone, Copy, Default)]
struct SplitMix64(u64);

impl SplitMix64 {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut mixed = self.0;
        mixed = (mixed ^ (mixed >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        mixed = (mixed ^ (mixed >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        mixed ^ (mixed >> 31)
    }

    /// A value in `range`.
    fn within(&mut self, range: core::ops::RangeInclusive<u64>) -> u64 {
        range.start() + self.next() % (range.end() - range.start() + 1)
    }
}

/// redb's page size, the unit in which unsynchronized writes land or are lost.
const PAGE: usize = 4096;

/// Each name in a directory, with its inode and whether it is a directory.
type Names = BTreeMap<OsString, (u64, bool)>;

/// The tree power loss left under a root: each path below it, with a file's bytes, or none for
/// a directory.
type Image = BTreeMap<PathBuf, Option<Vec<u8>>>;

/// Stable storage under `root` as the owner's synchronizations left it: each file's bytes and
/// each directory's names at its last synchronization, by inode.
struct Disk {
    root: PathBuf,
    files: HashMap<u64, Vec<u8>>,
    directories: HashMap<u64, Names>,
    /// The owner's synchronizations under `root` so far.
    calls: u64,
    sites: BTreeSet<(&'static str, u32, u32)>,
    random: SplitMix64,
}

fn names(directory: &Path) -> Names {
    fs::read_dir(directory)
        .unwrap()
        .map(|entry| {
            let entry = entry.unwrap();
            (entry.file_name(), (entry.ino(), entry.file_type().unwrap().is_dir()))
        })
        .collect()
}

impl Disk {
    /// Records the tree at `path` as synchronized.
    fn synchronized(&mut self, path: &Path) {
        let metadata = fs::metadata(path).unwrap();
        if metadata.is_dir() {
            let names = names(path);
            for name in names.keys() {
                self.synchronized(&path.join(name));
            }
            let _ = self.directories.insert(metadata.ino(), names);
        } else {
            let _ = self.files.insert(metadata.ino(), fs::read(path).unwrap());
        }
    }

    /// Counts one synchronization of `file`, opened at `path`, and records what it synchronizes.
    fn observe(
        &mut self,
        file: &fs::File,
        path: &Path,
        site: &'static core::panic::Location<'static>,
    ) {
        let _ = self.sites.insert((site.file(), site.line(), site.column()));
        self.calls += 1;
        let metadata = file.metadata().unwrap();
        if metadata.is_dir() {
            let _ = self.directories.insert(metadata.ino(), names(path));
        } else {
            let mut bytes = vec![0; usize::try_from(metadata.len()).unwrap()];
            file.read_exact_at(&mut bytes, 0).unwrap();
            let _ = self.files.insert(metadata.ino(), bytes);
        }
    }

    /// The tree power loss leaves now, choosing each unsynchronized name and page by `random`.
    fn image(&mut self) -> Image {
        let mut image = Image::new();
        let root = self.root.clone();
        let inode = fs::metadata(&root).unwrap().ino();
        self.directory(Some(&root), inode, Path::new(""), &mut image);
        image
    }

    /// Discards every name and byte not covered by a synchronization.
    fn stable(&self) -> Image {
        let mut image = Image::new();
        let mut directories = vec![(PathBuf::new(), fs::metadata(&self.root).unwrap().ino())];
        while let Some((relative, inode)) = directories.pop() {
            if let Some(names) = self.directories.get(&inode) {
                for (name, (inode, directory)) in names {
                    let path = relative.join(name);
                    if *directory {
                        let _ = image.insert(path.clone(), None);
                        directories.push((path, *inode));
                    } else {
                        // reason: a named file whose bytes never synchronized can reopen empty.
                        let bytes = match self.files.get(inode) {
                            Some(bytes) => bytes.clone(),
                            None => Vec::new(),
                        };
                        let _ = image.insert(path, Some(bytes));
                    }
                }
            }
        }
        image
    }

    /// Adds the names of directory `inode` that power loss keeps, read live at `live` while it
    /// is there: a name changed since the directory's synchronization keeps its synchronized or
    /// its current entry, by seed.
    fn directory(&mut self, live: Option<&Path>, inode: u64, relative: &Path, image: &mut Image) {
        #[expect(
            clippy::disallowed_methods,
            reason = "a directory never synchronized keeps no name through power loss"
        )]
        let synchronized = self.directories.get(&inode).cloned().unwrap_or_default();
        #[expect(
            clippy::disallowed_methods,
            reason = "a directory no longer present lists no name now"
        )]
        let current = live.map(names).unwrap_or_default();
        let all: BTreeSet<_> = synchronized.keys().chain(current.keys()).cloned().collect();
        for name in all {
            let (kept, now) = (synchronized.get(&name), current.get(&name));
            let chosen = if kept == now || self.random.next() & 1 == 0 { now } else { kept };
            let Some(&(chosen, is_directory)) = chosen else {
                continue;
            };
            let live = live
                .filter(|_| now.is_some_and(|now| now.0 == chosen))
                .map(|live| live.join(&name));
            let relative = relative.join(&name);
            if is_directory {
                let _ = image.insert(relative.clone(), None);
                self.directory(live.as_deref(), chosen, &relative, image);
            } else {
                let bytes = self.file(chosen, live.as_deref());
                let _ = image.insert(relative, Some(bytes));
            }
        }
    }

    /// The bytes power loss keeps of file `inode`, read live at `live` while it is there: its
    /// synchronized or its current length, and each page that changed
    /// since its synchronization with its synchronized or its current bytes, by seed.
    fn file(&mut self, inode: u64, live: Option<&Path>) -> Vec<u8> {
        #[expect(
            clippy::disallowed_methods,
            reason = "a file never synchronized keeps no byte through power loss"
        )]
        let mut kept = self.files.get(&inode).cloned().unwrap_or_default();
        let Some(live) = live else {
            return kept;
        };
        let mut now = fs::read(live).unwrap();
        // reason: a length change lands whole, as `set_len` and a journaled size do.
        let length = if self.random.next() & 1 == 0 { now.len() } else { kept.len() };
        // reason: either file length can leave a zero-filled hole in the other image.
        kept.resize(length, 0);
        now.resize(length, 0);
        for (kept, now) in kept.chunks_mut(PAGE).zip(now.chunks(PAGE)) {
            if kept != now && self.random.next() & 1 == 0 {
                kept.copy_from_slice(now);
            }
        }
        kept
    }
}

/// Stable storage under a root directory, observed at the owner's synchronizations: an image
/// loses a seeded part of everything not synchronized through `crate::sync`.
pub(crate) struct PowerLoss {
    disk: Arc<Mutex<Disk>>,
    observer: Observer,
    observing: Observing,
}

impl PowerLoss {
    /// Observes `root`, whose current tree is synchronized.
    pub(crate) fn new(root: &Path) -> Self {
        let mut disk = Disk {
            root: fs::canonicalize(root).unwrap(),
            files: HashMap::new(),
            directories: HashMap::new(),
            calls: 0,
            sites: BTreeSet::new(),
            random: SplitMix64::default(),
        };
        let root = disk.root.clone();
        disk.synchronized(&root);
        let disk = Arc::new(Mutex::new(disk));
        let observed = Arc::clone(&disk);
        let observer: Observer = Arc::new(move |file: &fs::File, path: &Path, site| {
            observed.lock().observe(file, path, site)
        });
        let observing = crate::sync::testing::observe(&root, Arc::clone(&observer));
        Self { disk, observer, observing }
    }

    /// Replaces the recorder with a callback owning both pre-sync images and Disk advancement.
    fn record(&mut self, observer: Observer) {
        self.observing =
            crate::sync::testing::observe(&self.disk.lock().root, Arc::clone(&observer));
        self.observer = observer;
    }

    /// Calls `capture` at each synchronization under the root before the recorder, so it sees
    /// the stable storage that precedes the synchronization, until the returned registration
    /// drops.
    pub(crate) fn before(&mut self, capture: Observer) -> Observing {
        let root = self.disk.lock().root.clone();
        let capturing = crate::sync::testing::observe(&root, capture);
        self.observing = crate::sync::testing::observe(&root, Arc::clone(&self.observer));
        capturing
    }

    /// Copies the stable image just before the first synchronization of forgotten flat rows.
    pub(crate) fn before_forgetting(&mut self, target: &Path) -> Observing {
        let target = target.to_path_buf();
        let disk = Arc::clone(&self.disk);
        let capture: Observer = Arc::new(move |_, path, _| {
            if path.file_name().is_some_and(|name| name == crate::store::view::FILE)
                && !target.join("store.redb").exists()
            {
                restore(&target, &disk.lock().stable());
            }
        });
        self.before(capture)
    }

    fn calls(&self) -> u64 {
        self.disk.lock().calls
    }

    pub(crate) fn restore_stable(&self, root: &Path) {
        restore(root, &self.disk.lock().stable());
    }
}

/// Restores only owned bytes and relative names, never source filesystem identities.
fn restore(root: &Path, image: &Image) {
    for entry in fs::read_dir(root).unwrap() {
        let path = entry.unwrap().path();
        if path.is_dir() {
            fs::remove_dir_all(path).unwrap();
        } else {
            fs::remove_file(path).unwrap();
        }
    }
    for (relative, bytes) in image {
        let path = root.join(relative);
        match bytes {
            Some(bytes) => fs::write(path, bytes).unwrap(),
            None => fs::create_dir(path).unwrap(),
        }
    }
}

/// Seeds of `store_images_survive_power_loss`, each a power loss in import and one in
/// range publication.
const SEEDS: u64 = 40;

fn pools(threads: usize) -> crate::Pools {
    let pool = || {
        let thread = std::thread::current();
        let name = thread.name().expect("the test names its workers").to_owned();
        Arc::new(
            ThreadPoolBuilder::new()
                .num_threads(threads)
                .thread_name(move |index| format!("{name}/{index}"))
                .build()
                .unwrap(),
        )
    };
    crate::Pools { state: pool(), closing: pool(), sync: crate::sync::testing::observed }
}

fn open(recovery: &Recovery, directory: &Path, threads: usize) -> Result<Arc<Store>, StoreError> {
    Store::open(
        directory,
        Arc::clone(&recovery.chain),
        Vec::new(),
        Some(Pruning {
            states: Some(NonZeroU32::new(8).unwrap()),
            blocks: Some(NonZeroU32::new(8).unwrap()),
        }),
        crate::Resources {
            hasher: crate::SeedableRandomState::fixed(),
            pools: pools(threads),
            budgets: crate::Budgets {
                cache_bytes: 64 << 20,
                open_files: crate::store::tests::OPEN_FILES,
            },
        },
        None,
        &crate::testing::RANDOMNESS,
    )
}

/// Runs `operation` until the first synchronization of the directory `root` at which `stop`
/// holds, where it stops as a process does: that synchronization does not happen, and every
/// write before it stays where the process left it, unsynchronized.
fn stopped_at(
    power: &mut PowerLoss,
    root: &Path,
    stop: fn(&Path) -> bool,
    operation: impl FnOnce(),
) {
    let root = root.to_path_buf();
    let observer: Observer = Arc::new(move |_, path, _| {
        assert!(
            std::thread::panicking() || path != root || !stop(&root),
            "the process stops before this synchronization"
        );
    });
    let stopping = power.before(observer);
    let stopped = std::panic::catch_unwind(core::panic::AssertUnwindSafe(operation));
    drop(stopping);
    assert!(stopped.is_err(), "the operation reached its stop");
}

/// The identity the main database at `path` records.
fn identity(path: &Path) -> [u8; crate::store::STORE_ID_BYTES] {
    let database = redb::Database::open(path).unwrap();
    let read = database.begin_read().unwrap();
    read.open_table(crate::store::STORE_ID).unwrap().get(()).unwrap().unwrap().value()
}

/// A creation that names its main and stops before synchronizing the store directory leaves the
/// name beside its staged proof. An open that stops at its first synchronization of the
/// directory, and a later one that completes, keep the main named however power loss then
/// selects the writes neither synchronized.
#[test]
fn a_main_named_before_a_stop_stays_named_through_later_opens() {
    let recovery = Recovery::new();
    let directory = shukuzo_test_utils::directory::scratch();
    let root = fs::canonicalize(directory.path()).unwrap().join("store");
    let mut power = PowerLoss::new(directory.path());
    stopped_at(
        &mut power,
        &root,
        |root| root.join("store.redb").exists(),
        || {
            drop(open(&recovery, &root, 1));
        },
    );
    assert!(root.join("store.redb").exists() && root.join("pending/store.redb").exists());
    stopped_at(&mut power, &root, |_| true, || drop(open(&recovery, &root, 1)));
    drop(open(&recovery, &root, 1).unwrap());
    for seed in 0..CREATION_SEEDS * 4 {
        let image = {
            let mut disk = power.disk.lock();
            disk.random = SplitMix64(seed);
            disk.image()
        };
        let restored = shukuzo_test_utils::directory::scratch();
        restore(restored.path(), &image);
        let path = restored.path().join("store");
        assert!(
            path.join("store.redb").exists(),
            "seed {seed}: {:?}",
            image.keys().collect::<Vec<_>>()
        );
        drop(open(&recovery, &path, 1).unwrap());
    }
}

/// A creation that publishes its state and stops before naming its main is finished by the next
/// creating open, which names the staged main: the store keeps the identity it was created with,
/// not the next caller's.
#[test]
fn a_creation_stopped_after_publishing_its_state_completes_forward() {
    let recovery = Recovery::new();
    let directory = shukuzo_test_utils::directory::scratch();
    let root = fs::canonicalize(directory.path()).unwrap().join("store");
    let mut power = PowerLoss::new(directory.path());
    stopped_at(
        &mut power,
        &root,
        |root| root.join(crate::store::view::FILE).exists() && !root.join("store.redb").exists(),
        || drop(open(&recovery, &root, 1)),
    );
    let staged = root.join("pending").join("store.redb");
    assert!(root.join(crate::store::view::FILE).exists() && staged.exists());
    assert!(!root.join("store.redb").exists());
    let created = identity(&staged);
    let store = Store::open(
        &root,
        Arc::clone(&recovery.chain),
        Vec::new(),
        Some(Pruning {
            states: Some(NonZeroU32::new(8).unwrap()),
            blocks: Some(NonZeroU32::new(8).unwrap()),
        }),
        crate::Resources {
            hasher: crate::SeedableRandomState::fixed(),
            pools: pools(1),
            budgets: crate::Budgets {
                cache_bytes: 64 << 20,
                open_files: crate::store::tests::OPEN_FILES,
            },
        },
        None,
        &crate::testing::OTHER_RANDOMNESS,
    )
    .unwrap();
    drop(store);
    assert_eq!(identity(&root.join("store.redb")), created);
    assert!(!root.join("pending").exists());
}

/// Stops a creation in `root` before the synchronization that makes its published state's name
/// durable, leaving the state, the intent and the staged main beside no main.
fn unnamed(power: &mut PowerLoss, recovery: &Recovery, root: &Path) {
    stopped_at(
        power,
        root,
        |root| root.join(crate::store::view::FILE).exists() && !root.join("store.redb").exists(),
        || drop(open(recovery, root, 1)),
    );
    assert!(root.join(crate::store::view::FILE).exists());
    assert!(root.join("pending").join("store.redb").exists() && !root.join("store.redb").exists());
}

/// A creating open over `root` with `pruning`, the test chain and `randomness`.
fn creating(
    recovery: &Recovery,
    root: &Path,
    pruning: Pruning,
    randomness: &crate::Randomness,
) -> Result<Arc<Store>, StoreError> {
    Store::open(
        root,
        Arc::clone(&recovery.chain),
        Vec::new(),
        Some(pruning),
        crate::Resources {
            hasher: crate::SeedableRandomState::fixed(),
            pools: pools(1),
            budgets: crate::Budgets {
                cache_bytes: 64 << 20,
                open_files: crate::store::tests::OPEN_FILES,
            },
        },
        None,
        randomness,
    )
}

/// The pruning `open` requests.
fn eight() -> Pruning {
    Pruning { states: Some(NonZeroU32::new(8).unwrap()), blocks: Some(NonZeroU32::new(8).unwrap()) }
}

/// A creation that published its state and stopped before that state's name was durable is
/// finished by an open that makes the state durable before it names the main: power lost after
/// the main is named, keeping only that name of what no synchronization covered, leaves a pair.
#[test]
fn forward_completion_makes_the_state_durable_before_naming_the_main() {
    let recovery = Recovery::new();
    let directory = shukuzo_test_utils::directory::scratch();
    let root = fs::canonicalize(directory.path()).unwrap().join("store");
    let mut power = PowerLoss::new(directory.path());
    unnamed(&mut power, &recovery, &root);
    stopped_at(
        &mut power,
        &root,
        |root| root.join("store.redb").exists(),
        || {
            drop(open(&recovery, &root, 1));
        },
    );
    let mut image = power.disk.lock().stable();
    let main = fs::read(root.join("store.redb")).unwrap();
    let _ = image.insert(PathBuf::from("store").join("store.redb"), Some(main));
    let restored = shukuzo_test_utils::directory::scratch();
    restore(restored.path(), &image);
    let path = restored.path().join("store");
    assert!(path.join(crate::store::view::FILE).exists(), "{:?}", image.keys().collect::<Vec<_>>());
    drop(open(&recovery, &path, 1).unwrap());
}

/// A staged main of one creation beside the published state of another is refused before
/// anything is named: the directory and both databases stay as they were.
#[test]
fn forward_completion_refuses_a_pair_of_two_creations_before_naming() {
    let recovery = Recovery::new();
    let directory = shukuzo_test_utils::directory::scratch();
    let root = fs::canonicalize(directory.path()).unwrap().join("store");
    let mut power = PowerLoss::new(directory.path());
    unnamed(&mut power, &recovery, &root);
    let other = shukuzo_test_utils::directory::scratch();
    let other_root = fs::canonicalize(other.path()).unwrap().join("store");
    let mut other_power = PowerLoss::new(other.path());
    stopped_at(
        &mut other_power,
        &other_root,
        |root| root.join(crate::store::view::FILE).exists() && !root.join("store.redb").exists(),
        || drop(creating(&recovery, &other_root, eight(), &crate::testing::OTHER_RANDOMNESS)),
    );
    let _ = fs::copy(
        other_root.join("pending").join("store.redb"),
        root.join("pending").join("store.redb"),
    )
    .unwrap();
    let before = crate::store::tests::tree(&root);
    let refused = creating(&recovery, &root, eight(), &crate::testing::RANDOMNESS).map(drop);
    assert!(matches!(refused, Err(StoreError::RecordMismatch)), "{refused:?}");
    assert!(crate::store::tests::tree(&root) == before, "the refused open changed the directory");
}

/// A valid unnamed pair under a request it refuses, or under an open of existing stores only,
/// is left as it was.
#[test]
fn forward_completion_names_nothing_for_a_refused_request() {
    let recovery = Recovery::new();
    let directory = shukuzo_test_utils::directory::scratch();
    let root = fs::canonicalize(directory.path()).unwrap().join("store");
    let mut power = PowerLoss::new(directory.path());
    unnamed(&mut power, &recovery, &root);
    let before = crate::store::tests::tree(&root);
    let mismatched = Pruning { states: None, blocks: Some(NonZeroU32::new(8).unwrap()) };
    let refused = creating(&recovery, &root, mismatched, &crate::testing::RANDOMNESS).map(drop);
    assert!(matches!(refused, Err(StoreError::PruningMismatch { stored: _ })), "{refused:?}");
    assert!(crate::store::tests::tree(&root) == before, "the refused open changed the directory");
    let existing = Store::open_existing(
        &root,
        Arc::clone(&recovery.chain),
        Vec::new(),
        crate::Resources {
            pools: pools(1),
            budgets: crate::Budgets {
                cache_bytes: 64 << 20,
                open_files: crate::store::tests::OPEN_FILES,
            },
            hasher: crate::SeedableRandomState::fixed(),
        },
    )
    .map(drop);
    assert!(matches!(existing, Err(StoreError::MissingStore)), "{existing:?}");
    assert!(crate::store::tests::tree(&root) == before, "the existing-only open changed it");
}

/// Closes and prunes as the node does after each commit.
fn settle(store: &Store) -> Result<(), StoreError> {
    Recovery::settle(store)?;
    store.prune().map(drop)
}

/// Whether step `index` imports its block through the SDK client's operations.
fn operates(recovery: &Recovery, index: usize) -> bool {
    recovery.changes[index].2 == sp_storage::StateVersion::V1 && index.is_multiple_of(4)
}

/// Imports block index `index + 1`, then settles: through `Store::commit`, or, for a block under the state version of the
/// code that executes it, through the SDK client's import and finality operations.
fn step(recovery: &Recovery, store: &Store, index: usize) -> Result<(), StoreError> {
    if operates(recovery, index) {
        recovery.operate(store, index)?;
    } else {
        recovery.step(store, index)?;
    }
    settle(store)
}

#[test]
fn finalized_change_order_survives_reopen_and_later_import() {
    let recovery = Recovery::new();
    let directories =
        [shukuzo_test_utils::directory::scratch(), shukuzo_test_utils::directory::scratch()];
    let expected = open(&recovery, directories[0].path(), 1).unwrap();
    let mut actual = open(&recovery, directories[1].path(), 1).unwrap();
    recovery.bootstrap(&expected).unwrap();
    recovery.bootstrap(&actual).unwrap();

    for index in 0..=4 {
        step(&recovery, &expected, index).unwrap();
        step(&recovery, &actual, index).unwrap();
        {
            let read = actual.core.db.begin_read().unwrap();
            for row in read.open_table(crate::changes::CHANGES).unwrap().iter().unwrap() {
                let (key, _) = row.unwrap();
                assert!(
                    read.open_table(crate::changes::ORDER)
                        .unwrap()
                        .get(key.value())
                        .unwrap()
                        .is_none(),
                    "finalized block {}",
                    key.value().number
                );
            }
        }
        assert_snapshot(&snapshot(&actual), &snapshot(&expected), index as u64);
        if index == 0 {
            let before = snapshot(&actual);
            drop(actual);
            actual = open(&recovery, directories[1].path(), 1).unwrap();
            assert_snapshot(&snapshot(&actual), &before, index as u64);
        }
    }
}

fn assert_snapshot(actual: &[Vec<u8>], expected: &[Vec<u8>], seed: u64) {
    let names = [
        "state",
        "children",
        "blocks",
        "changes",
        "import order",
        "journals",
        "merkle",
        "drained",
        "files",
        "resume",
        "metadata",
        "chain",
        "published merkle",
        "authority set",
        "key lookup",
        "bodies",
        "code history",
        "heap pages history",
    ];
    assert_eq!(actual.len(), names.len());
    assert_eq!(expected.len(), names.len());
    let differences = || {
        actual
            .iter()
            .zip(expected)
            .zip(names)
            .filter(|((actual, expected), _)| actual != expected)
            .map(|((actual, expected), name)| {
                (
                    name,
                    (actual.len(), sp_crypto_hashing::blake2_256(actual)),
                    (expected.len(), sp_crypto_hashing::blake2_256(expected)),
                )
            })
            .collect::<Vec<_>>()
    };
    assert!(actual == expected, "seed {seed}: differing snapshot tables {:?}", differences());
}

/// Publishes one authenticated range from the workload's committed writer input.
fn record(
    store: &Arc<Store>,
    files: &[(Kind, u32, Vec<u8>)],
    index: usize,
) -> Result<(), StoreError> {
    use std::io::Write as _;
    let (kind, from, bytes) = &files[index];
    let pending = store.pending()?;
    let mut temporary =
        tempfile::NamedTempFile::new_in(pending.path()).map_err(StoreError::Create)?;
    temporary.write_all(bytes).map_err(StoreError::Write)?;
    let budget = crate::store::tests::budget();
    let _ = crate::close::testing::written(store, temporary, &budget, kind, *from)?.record()?;
    Ok(())
}

/// Each file the files table of `store` references holds the bytes of its identity.
fn intact(store: &Store, seed: u64) {
    for (_, file::Record { file, .. }) in rows(store) {
        let bytes = fs::read(store.core.directory.join(file.name()));
        assert!(
            bytes.is_ok_and(
                |bytes| File::import(&mut bytes.as_slice()).is_ok_and(|read| read == file)
            ),
            "seed {seed}: referenced file {} is lost",
            file.name()
        );
    }
}

/// Flips one bit in the native footer, which every kept reader consumes.
fn damage_footer(path: &Path, length: u64, random: &mut SplitMix64) {
    let mut bytes = fs::read(path).unwrap();
    let bit =
        random.within((length - file::packed::tests::PACKED_FOOTER as u64) * 8..=length * 8 - 1);
    bytes[usize::try_from(bit / 8).unwrap()] ^= 1 << (bit % 8);
    fs::write(path, &bytes).unwrap();
}

/// What the fault-free import and range publication of `store_images_survive_power_loss`
/// synchronized and kept.
struct Reference {
    /// The import's synchronizations.
    calls: u64,
    /// The range publication's synchronizations.
    recordings: u64,
    /// The store's snapshot at each block.
    expected: BTreeMap<u32, Vec<Vec<u8>>>,
    /// The files range publication imports, in order.
    written: Vec<(Kind, u32, Vec<u8>)>,
    /// The receiver's snapshot before range publication and after each written file.
    accepted: Vec<Vec<Vec<u8>>>,
}

impl Reference {
    fn recover_import(
        &self,
        recovery: &Recovery,
        path: &Path,
        seed: u64,
        mut random: SplitMix64,
        reached: u32,
    ) -> (SplitMix64, bool) {
        let expected = &self.expected;
        let first = recovery.headers[0].number;
        let last = recovery.headers.last().unwrap().number;
        let store = open(recovery, path, 1).unwrap();
        intact(&store, seed);
        for index in (0..recovery.changes.len()).filter(|index| operates(recovery, *index)) {
            let hash = recovery.headers[index + 1].hash();
            assert_eq!(
                sc_client_api::backend::AuxStore::get_aux(&*store, hash.as_bytes())
                    .unwrap()
                    .is_some(),
                store.number(hash).unwrap().is_some(),
                "seed {seed}: block {} and its auxiliary write recovered apart",
                recovery.headers[index + 1].number
            );
        }
        let head = match store.head() {
            Some((head, _)) => head,
            None => {
                recovery.bootstrap(&store).unwrap();
                first
            }
        };
        settle(&store).unwrap();
        // A cut during the current finality operation can lose only that operation.
        assert!(
            head <= reached && reached - head <= 1,
            "seed {seed}: recovered {head}, reached {reached}"
        );
        let lost = head < reached;
        assert_snapshot(&snapshot(&store), &expected[&head], seed);
        for index in (head - first) as usize..recovery.changes.len() {
            step(recovery, &store, index).unwrap();
        }
        assert_snapshot(&snapshot(&store), &expected[&last], seed);

        let files = rows(&store);
        assert!(!files.is_empty(), "native recovery retains immutable files");
        let ((kind, from), file::Record { file, .. }) =
            &files[random.within(0..=files.len() as u64 - 1) as usize];
        let damaged = store.core.directory.join(file.name());
        let length = fs::metadata(&damaged).unwrap().len();
        drop(store);
        damage_footer(&damaged, length, &mut random);
        let refused = open(recovery, path, 1).and_then(|store| {
            let pin = store.pin(kind, *from)?;
            let mut rows = pin.scan_blocks(
                512 << 20,
                pin.range(),
                None,
                crate::generation::Direction::Forward,
            )?;
            while let Some(required) = rows.required()? {
                drop(rows.read(required)?);
            }
            Ok(())
        });
        let Err(error) = refused else {
            panic!("seed {seed}: damaged native content was accepted");
        };
        assert!(error.kind() == ErrorKind::Backend, "seed {seed}: {error:?}");

        (random, lost)
    }

    fn recover_record(
        &self,
        recovery: &Recovery,
        path: &Path,
        seed: u64,
        mut random: SplitMix64,
        reached: usize,
    ) {
        let (written, accepted) = (&self.written, &self.accepted);
        let receiver = open(recovery, path, 1).unwrap();
        intact(&receiver, seed);
        let recovered = snapshot(&receiver);
        // reason: a test store's range publication commits its flat rows to the state database
        // first, so a cut before the chain database's commit recovers the next prefix's flat
        // tables, the snapshot's first two, beside this prefix's chain tables.
        let position = accepted.iter().position(|accepted| *accepted == recovered).or_else(|| {
            accepted
                .windows(2)
                .position(|pair| pair[1][..2] == recovered[..2] && pair[0][2..] == recovered[2..])
        });
        let Some(position) = position else {
            panic!("seed {seed}: range publication recovered no committed prefix")
        };
        // reason: every range publication commit is synchronized, so only the one in flight may be lost.
        assert!(
            (reached.saturating_sub(1)..=reached).contains(&position),
            "seed {seed}: recovered {position}, reached {reached}"
        );
        for index in position..written.len() {
            record(&receiver, written, index).unwrap();
        }
        assert_eq!(snapshot(&receiver), accepted[written.len()], "seed {seed}");

        let (kind, from, bytes) = &written[random.within(0..=written.len() as u64 - 1) as usize];
        let file = File::import(&mut bytes.as_slice()).unwrap();
        let damaged = receiver.core.directory.join(file.name());
        drop(receiver);
        let receiver = open(recovery, path, 1).unwrap();
        damage_footer(&damaged, bytes.len() as u64, &mut random);
        let read = || -> Result<(), StoreError> {
            let pin = receiver.pin(kind, *from)?;
            let mut rows = pin.scan_blocks(
                512 << 20,
                pin.range(),
                None,
                crate::generation::Direction::Forward,
            )?;
            while let Some(required) = rows.required()? {
                drop(rows.read(required)?);
            }
            Ok(())
        };
        let Err(error) = read() else {
            panic!("seed {seed}: kept reader accepted a damaged footer")
        };
        assert!(
            error.kind() == ErrorKind::Backend && error.file() == Some(file),
            "seed {seed}: {error:?}"
        );
        assert!(damaged.exists());
        record(
            &receiver,
            written,
            written.iter().position(|row| row.0 == *kind && row.1 == *from).unwrap(),
        )
        .unwrap();
        assert_eq!(fs::read(&damaged).unwrap(), *bytes);
        read().unwrap();
        assert_eq!(receiver.pin(kind, *from).unwrap().file(), file);
    }
}

/// The written files `store` references in `directory`, in the order range publication imports them.
fn closed(store: &Store, directory: &Path) -> Vec<(Kind, u32, Vec<u8>)> {
    let read = store.core.db.begin_read().unwrap();
    let mut files: Vec<_> = read
        .open_table(FILES)
        .unwrap()
        .iter()
        .unwrap()
        .map(|row| {
            let (key, value) = row.unwrap();
            let (kind, from) = key.value();
            let bytes = fs::read(directory.join(value.value().file.name())).unwrap();
            (kind, from, bytes)
        })
        // reason: storage changes are written after their entry's snapshot before their range,
        // which no entry of this first file range has; chain files are the store's own.
        .filter(|(kind, _, _)| {
            matches!(kind, Kind::Storage(_))
                && !matches!(kind, Kind::Storage(file::Storage::Changes(entry)) if *entry != Entry::Extrinsics)
        })
        .collect();
    files.sort_by_key(|(kind, from, _)| {
        let order = match kind {
            Kind::Storage(file::Storage::Snapshot(_)) => 0,
            Kind::Storage(file::Storage::Changes(_)) => 1,
            Kind::Chain(_) => 2,
        };
        (order, *from)
    });
    files
}

/// Imports the workload over pools of 1, 2 and 8 threads: every closing writes the same files.
#[test]
fn closing_is_thread_count_independent() {
    let recovery = Recovery::new();
    let files = [1, 2, 8].map(|threads| {
        let directory = shukuzo_test_utils::directory::scratch();
        let store = open(&recovery, directory.path(), threads).unwrap();
        recovery.bootstrap(&store).unwrap();
        let captured = || {
            rows(&store)
                .into_iter()
                .map(|(key, record)| {
                    let bytes = fs::read(directory.path().join(record.file.name())).unwrap();
                    (key, record, bytes)
                })
                .collect::<Vec<_>>()
        };
        let mut files = vec![captured()];
        for index in 0..recovery.changes.len() {
            step(&recovery, &store, index).unwrap();
            files.push(captured());
        }
        files
    });
    assert!(files[0].iter().any(|rows| rows.len() > 10));
    for (threads, actual) in [(2, &files[1]), (8, &files[2])] {
        let different = files[0]
            .iter()
            .zip(actual)
            .enumerate()
            .find(|(_, (expected, actual))| expected != actual);
        assert!(
            different.is_none(),
            "canonical records/bytes differ between 1 and {threads} workers at {different:?}"
        );
        assert_eq!(files[0].len(), actual.len(), "closing count for 1 and {threads} workers");
    }
}

fn rows(store: &Store) -> Vec<((Kind, u32), file::Record)> {
    let read = store.core.db.begin_read().unwrap();
    read.open_table(FILES)
        .unwrap()
        .iter()
        .unwrap()
        .map(|row| {
            let (key, value) = row.unwrap();
            (key.value(), value.value())
        })
        .collect()
}

/// Reading kept headers, for a merkle proof or a finalized block, pins block files alone, so a
/// missing body file, which range publication repairs against that proof, never hides them.
#[test]
fn missing_body_file_keeps_headers() {
    let recovery = Recovery::new();
    let directory = shukuzo_test_utils::directory::scratch();
    let store = open(&recovery, directory.path(), 1).unwrap();
    recovery.bootstrap(&store).unwrap();
    step(&recovery, &store, 0).unwrap();
    step(&recovery, &store, 1).unwrap();
    for ((kind, _), file::Record { file, .. }) in rows(&store) {
        if matches!(
            kind,
            Kind::Storage(
                file::Storage::Snapshot(Entry::Extrinsics)
                    | file::Storage::Changes(Entry::Extrinsics)
            )
        ) {
            fs::remove_file(directory.path().join(file.name())).unwrap();
        }
    }
    let number = recovery.headers[1].number;
    assert_eq!(
        store
            .finalized(Some(&sp_runtime::generic::BlockId::Number(number)))
            .unwrap()
            .unwrap()
            .header(),
        &recovery.headers[1]
    );
}

/// Seeds of `recorded_creation_images_leave_no_store` at each synchronization of creation.
const CREATION_SEEDS: u64 = 4;

/// Opens one recorded creation image, preserving the creation recovery assertions.
fn recover_creation(recovery: &Recovery, image: &Image, loss: u64, seed: u64, calls: u64) -> bool {
    let directory = shukuzo_test_utils::directory::scratch();
    restore(directory.path(), image);
    let path = directory.path().join("store");
    let pool = || crate::store::tests::pools();
    let complete = match Store::open_existing(
        &path,
        Arc::clone(&recovery.chain),
        Vec::new(),
        crate::Resources {
            pools: pool(),
            budgets: crate::Budgets {
                cache_bytes: 64 << 20,
                open_files: crate::store::tests::OPEN_FILES,
            },
            hasher: crate::SeedableRandomState::fixed(),
        },
    ) {
        Ok(store) => {
            assert_eq!(store.head(), None, "loss {loss}, seed {seed}");
            true
        }
        Err(error) => {
            assert!(
                loss <= calls && matches!(&error, StoreError::MissingStore),
                "loss {loss}, seed {seed}: {error:?}, names {:?}",
                image.keys().collect::<Vec<_>>()
            );
            false
        }
    };
    let store = open(recovery, &path, 1).unwrap();
    recovery.bootstrap(&store).unwrap();
    // reason: closing leaves no file of its own in `pending`.
    assert!(match fs::read_dir(path.join("pending")) {
        Ok(mut entries) => entries.next().is_none(),
        Err(error) => error.kind() == std::io::ErrorKind::NotFound,
    });
    complete
}

/// Seeds of the second power loss, during the open that recovers a creation image.
const RECOVERY_SEEDS: u64 = 2;

/// The image power loss leaves when it strikes before synchronization `loss` of `operation`
/// under `seed`, made by running `operation` again in a new root that `prepare` fills and that
/// counts as synchronized.
fn image_before(
    loss: u64,
    seed: u64,
    prepare: impl FnOnce(&Path),
    operation: impl FnOnce(&Path),
) -> Image {
    let root = shukuzo_test_utils::directory::scratch();
    prepare(root.path());
    let mut observed = PowerLoss::new(root.path());
    let image = Arc::new(Mutex::new(None));
    let observer: Observer = {
        let (disk, image) = (Arc::clone(&observed.disk), Arc::clone(&image));
        Arc::new(move |_, _, _| {
            if std::thread::panicking() {
                return;
            }
            let mut disk = disk.lock();
            if disk.calls + 1 == loss {
                disk.random = SplitMix64(seed);
                *image.lock() = Some(disk.image());
            }
        })
    };
    let capturing = observed.before(observer);
    operation(root.path());
    drop(capturing);
    let image = image.lock().take();
    image.expect("the operation reaches the synchronization")
}

/// Opens a creation image while power is lost at each synchronization of that open, and opens
/// each image the second loss leaves to completion. Each second image is made again from its
/// synchronization and seed when it is checked, so one image is held at a time.
fn recover_creation_twice(recovery: &Recovery, image: &Image) {
    let recover = |root: &Path| drop(open(recovery, &root.join("store"), 1).unwrap());
    let directory = shukuzo_test_utils::directory::scratch();
    restore(directory.path(), image);
    let counted = PowerLoss::new(directory.path());
    recover(directory.path());
    let calls = counted.calls();
    drop(counted);
    for loss in 1..=calls {
        for seed in 0..RECOVERY_SEEDS {
            let second = image_before(loss, seed, |root| restore(root, image), recover);
            let directory = shukuzo_test_utils::directory::scratch();
            restore(directory.path(), &second);
            let reopened = open(recovery, &directory.path().join("store"), 1);
            assert!(
                reopened.as_ref().is_ok_and(|store| store.head().is_none()),
                "{:?}, names {:?}",
                reopened.as_ref().err(),
                second.keys().collect::<Vec<_>>()
            );
        }
    }
}

/// Power lost at each synchronization of a store's creation, or after it, with seeded writes and
/// names lost, leaves no store, which a reader refuses and opening creates again, or a complete
/// store; once creation returns, always a complete store. Each synchronization is recorded once,
/// before it takes effect, and each image is recovered before the next is made. Power lost again
/// at each synchronization of the open that recovers an image leaves an image that opens; those
/// images are made again from their synchronization and seed, so one is held at a time.
#[test]
fn recorded_creation_images_leave_no_store() {
    let cuts: Arc<[u64]> = (0..CREATION_SEEDS).collect();
    let recovery = Arc::new(Recovery::new());
    let reference = shukuzo_test_utils::directory::scratch();
    let mut observed = PowerLoss::new(reference.path());
    let complete = Arc::new(Mutex::new(Vec::new()));
    let interrupted = Arc::new(Mutex::new(Vec::new()));
    let observer: Observer = {
        let (disk, cuts, recovery, complete, interrupted) = (
            Arc::clone(&observed.disk),
            Arc::clone(&cuts),
            Arc::clone(&recovery),
            Arc::clone(&complete),
            Arc::clone(&interrupted),
        );
        Arc::new(move |_, _, _| {
            if std::thread::panicking() {
                return;
            }
            let loss = disk.lock().calls + 1;
            for &seed in cuts.iter() {
                let image = {
                    let mut disk = disk.lock();
                    disk.random = SplitMix64(seed);
                    disk.image()
                };
                let recovered = recover_creation(&recovery, &image, loss, seed, loss);
                complete.lock().push(recovered);
                interrupted.lock().push((loss, seed));
            }
        })
    };
    let capturing = observed.before(observer);
    let mut store = None;
    let driven = std::panic::catch_unwind(core::panic::AssertUnwindSafe(|| {
        store = Some(open(&recovery, &reference.path().join("store"), 1).unwrap());
        drop(store.take());
    }));
    drop(capturing);
    drop(store);
    if let Err(panic) = driven {
        std::panic::resume_unwind(panic);
    }
    let calls = observed.calls();
    assert!(calls > 0);
    eprintln!("creation image sites: {:?}", observed.disk.lock().sites);
    for &seed in cuts.iter() {
        let image = {
            let mut disk = observed.disk.lock();
            disk.random = SplitMix64(seed);
            disk.image()
        };
        let recovered = recover_creation(&recovery, &image, calls + 1, seed, calls);
        complete.lock().push(recovered);
    }
    let complete = complete.lock();
    assert_eq!(complete.len() as u64, (calls + 1) * CREATION_SEEDS);
    assert!(complete.contains(&true) && complete.contains(&false), "{complete:?}");
    let create = |root: &Path| drop(open(&recovery, &root.join("store"), 1).unwrap());
    for &(loss, seed) in interrupted.lock().iter() {
        recover_creation_twice(&recovery, &image_before(loss, seed, |_| {}, create));
    }
}

/// A store opened in a directory while another creates its store there is refused, so it neither
/// removes the other's `pending` database nor commits beside it.
#[test]
fn concurrent_creation_is_refused() {
    let pool = || crate::store::tests::pools();
    let directory = shukuzo_test_utils::directory::scratch();
    let path = directory.path().join("store");
    let tried = Arc::new(AtomicBool::new(false));
    let second = Arc::new(Mutex::new(None));
    let observer: Observer = {
        let (path, tried, second) = (path.clone(), Arc::clone(&tried), Arc::clone(&second));
        Arc::new(move |_: &fs::File, _: &Path, _| {
            if path.join("pending").join("store.redb").exists()
                && !tried.swap(true, Ordering::SeqCst)
            {
                let opened = Store::open(
                    &path,
                    chain(&[shukuzo_test_support::spec::small_genesis()]),
                    Vec::new(),
                    None,
                    crate::Resources {
                        hasher: crate::SeedableRandomState::fixed(),
                        pools: pool(),
                        budgets: crate::Budgets {
                            cache_bytes: 64 << 20,
                            open_files: crate::store::tests::OPEN_FILES,
                        },
                    },
                    None,
                    &crate::testing::RANDOMNESS,
                );
                *second.lock() = Some(opened.map(drop));
            }
        })
    };
    let observing = crate::sync::testing::observe(directory.path(), observer);
    let first = Store::open(
        &path,
        chain(&[shukuzo_test_support::spec::small_genesis()]),
        Vec::new(),
        None,
        crate::Resources {
            hasher: crate::SeedableRandomState::fixed(),
            pools: pool(),
            budgets: crate::Budgets {
                cache_bytes: 64 << 20,
                open_files: crate::store::tests::OPEN_FILES,
            },
        },
        None,
        &crate::testing::RANDOMNESS,
    );
    drop(observing);
    let refused = |result: &Result<(), StoreError>| matches!(result, Err(StoreError::StoreBusy));
    let second = second.lock().take().unwrap();
    assert!(refused(&second), "{second:?}");
    let first = first.unwrap();
    assert!(refused(
        &Store::open_existing(
            &path,
            chain(&[shukuzo_test_support::spec::small_genesis()]),
            Vec::new(),
            crate::Resources {
                pools: pool(),
                budgets: crate::Budgets {
                    cache_bytes: 64 << 20,
                    open_files: crate::store::tests::OPEN_FILES
                },
                hasher: crate::SeedableRandomState::fixed()
            }
        )
        .map(drop)
    ));
    drop(first);
    drop(
        Store::open_existing(
            &path,
            chain(&[shukuzo_test_support::spec::small_genesis()]),
            Vec::new(),
            crate::Resources {
                pools: pool(),
                budgets: crate::Budgets {
                    cache_bytes: 64 << 20,
                    open_files: crate::store::tests::OPEN_FILES,
                },
                hasher: crate::SeedableRandomState::fixed(),
            },
        )
        .unwrap(),
    );
}

/// Seeds of `gap_images_survive_power_loss`.
const GAP_SEEDS: u64 = 24;

/// Warp-syncs `store` to `headers`' last block and imports the blocks below it newest first, as
/// backfill keeps them, in responses of `response_blocks`.
fn gap(
    chain: &crate::store::backend::tests::Signed,
    store: &Arc<Store>,
    headers: &[shukuzo_core::block::Header],
    response_blocks: usize,
) -> Result<(), StoreError> {
    use parity_scale_codec::DecodeAll as _;
    let target = headers.last().unwrap();
    if store.head().is_none() {
        let fragment = |header: &shukuzo_core::block::Header| crate::finality::WarpSyncFragment {
            header: header.clone(),
            justification: sp_consensus_grandpa::GrandpaJustification::decode_all(
                &mut chain.justify(header).as_slice(),
            )
            .unwrap(),
        };
        store.warp(&[fragment(&headers[0]), fragment(target)])?;
        let mut operation = store.begin_operation()?;
        let _ = operation.reset_storage(chain.storage(), sp_storage::StateVersion::V1)?;
        operation.set_block_data(
            target.clone(),
            Some(Vec::new()),
            None,
            None,
            NewBlockState::Final,
        )?;
        store.commit_operation(operation)?;
    }
    let lowest = store.lowest_block()?.unwrap().number;
    let pending: Vec<_> = headers
        .iter()
        .enumerate()
        .rev()
        .filter(|(_, header)| header.number < lowest && header.number != 0)
        .collect();
    for response in pending.chunks(response_blocks) {
        let _ = crate::testing::record_ancestry(
            store,
            response.iter().map(|&(_, header)| (header.clone(), Vec::new())).collect(),
        )?;
    }
    Ok(())
}
