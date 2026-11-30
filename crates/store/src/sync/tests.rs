use crate::finality::Finalized;
use crate::store::SEGMENT_BLOCKS;
use crate::store::backend::tests::Signed;
use crate::store::drain::tests::History;
use crate::{Store, Unfinalized};
use parity_scale_codec::Encode as _;
use parking_lot::Mutex;
use sp_runtime::traits::BlakeTwo256;
use sp_state_machine::{InMemoryBackend, StorageCollection};
use sp_storage::StateVersion;
use std::collections::{BTreeSet, HashMap};
use std::ffi::OsStr;
use std::io::{Read as _, Seek as _};
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::Arc;

const CHILD: &str = "SHUKUZO_TEST_FAILED_SYNCHRONIZATION_CHILD";
const TEST: &str = "sync::tests::failed_synchronization_aborts_after_its_error";
const PATH: &str = "/store/chains/finney/store.redb";

struct StderrLogger;

impl log::Log for StderrLogger {
    fn enabled(&self, _: &log::Metadata<'_>) -> bool {
        true
    }

    fn log(&self, record: &log::Record<'_>) {
        eprintln!("{} {}", record.level(), record.args());
    }

    fn flush(&self) {}
}

fn log_to_stderr() {
    log::set_logger(&StderrLogger).unwrap();
    log::set_max_level(log::LevelFilter::Trace);
}

/// A pipe, which no file system synchronizes, stands in for a disk whose synchronization fails.
fn unsynchronizable() -> std::fs::File {
    let (_, writer) = std::io::pipe().unwrap();
    std::fs::File::from(std::os::fd::OwnedFd::from(writer))
}

/// A synchronization no test registered is issued, and a failed one aborts the process after one
/// Error line naming the path and the cause.
#[test]
fn failed_synchronization_aborts_after_its_error() {
    #[expect(
        clippy::disallowed_methods,
        reason = "the re-executed test binary learns its role from the environment, the only channel the test runner leaves it"
    )]
    let child = std::env::var_os(CHILD).is_some();
    if child {
        log_to_stderr();
        // reason: no test registered the path, so the synchronization is issued and fails.
        super::file(super::testing::observed, &unsynchronizable(), Path::new(PATH));
        eprintln!("synchronization returned");
        return;
    }
    let cause = unsynchronizable().sync_all().unwrap_err();
    let mut stderr = tempfile::tempfile().unwrap();
    let status = Command::new(std::env::current_exe().unwrap())
        .args(["--exact", TEST, "--nocapture"])
        .env(CHILD, "1")
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(stderr.try_clone().unwrap())
        .status()
        .unwrap();
    stderr.rewind().unwrap();
    let mut output = String::new();
    let _ = stderr.read_to_string(&mut output).unwrap();
    assert_eq!(
        std::os::unix::process::ExitStatusExt::signal(&status),
        Some(6),
        "{status}: {output}"
    );
    assert_eq!(
        output.lines().collect::<Vec<_>>(),
        [format!("ERROR cannot synchronize {PATH}: {cause}")],
        "{output}"
    );
}

/// A synchronization under a directory a test registered calls its observer instead of the
/// system call, so a file that cannot be synchronized returns.
#[test]
fn registered_synchronization_is_observed_not_issued() {
    let directory = shukuzo_test_utils::directory::scratch();
    let calls = Arc::new(core::sync::atomic::AtomicUsize::new(0));
    let observer: super::testing::Observer = Arc::new({
        let calls = Arc::clone(&calls);
        move |_, _, _| {
            let _ = calls.fetch_add(1, core::sync::atomic::Ordering::Relaxed);
        }
    });
    let observing = super::testing::observe(directory.path(), observer);
    let path = std::fs::canonicalize(directory.path()).unwrap().join("file");
    super::file(super::testing::observed, &unsynchronizable(), &path);
    super::data(super::testing::observed, &unsynchronizable(), &path);
    drop(observing);
    assert_eq!(calls.load(core::sync::atomic::Ordering::Relaxed), 2);
}

/// What one synchronization under a store's directory made durable.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
enum Synced {
    /// One of a flushed commit's two syncs of the chain database: the commit's new header slot,
    /// then the swap making it the primary one.
    Chain,
    /// One of a flushed commit's two syncs of the state database.
    State,
    /// redb's sync of a database file it grew, making the length durable before a commit's
    /// header names it (redb 4.2.0 `page_manager.rs:1584-1590`): the database's own, whatever
    /// the transaction writes.
    Grown,
    /// A written file, by its path relative to the store's directory.
    File(PathBuf),
    /// A directory relative to the store's, making the names written in it durable.
    Directory(PathBuf),
}

/// Records each synchronization under the store directory `directory` until the registration
/// drops. A database sync is the database's growth when the file is longer than at its last sync.
fn recorded(directory: &Path) -> (Arc<Mutex<Vec<Synced>>>, super::testing::Observing) {
    let root = std::fs::canonicalize(directory).unwrap();
    let lengths: HashMap<PathBuf, u64> = std::fs::read_dir(&root)
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .filter(|path| path.extension() == Some(OsStr::new("redb")))
        .map(|path| {
            let length = std::fs::metadata(&path).unwrap().len();
            (path, length)
        })
        .collect();
    let lengths = Mutex::new(lengths);
    let synced = Arc::new(Mutex::new(Vec::new()));
    let observer: super::testing::Observer = Arc::new({
        let (root, synced) = (root.clone(), Arc::clone(&synced));
        move |file, path, _| {
            let relative = path.strip_prefix(&root).unwrap().to_path_buf();
            let metadata = file.metadata().unwrap();
            let entry = if metadata.is_dir() {
                Synced::Directory(relative)
            } else if path.extension() == Some(OsStr::new("redb")) {
                let previous = lengths
                    .lock()
                    .insert(path.to_path_buf(), metadata.len())
                    .expect("the store opened its databases before the observation");
                match (metadata.len() > previous, relative.to_str()) {
                    (true, _) => Synced::Grown,
                    (false, Some("store.redb")) => Synced::Chain,
                    (false, Some(crate::store::view::FILE)) => Synced::State,
                    (false, _) => panic!("a sync of the database {relative:?}"),
                }
            } else {
                Synced::File(relative)
            };
            synced.lock().push(entry);
        }
    });
    let observing = super::testing::observe(&root, observer);
    (synced, observing)
}

/// `synced` without the databases' growth, each file named by its directory.
fn shape(synced: &[Synced]) -> Vec<Synced> {
    synced
        .iter()
        .filter(|synced| **synced != Synced::Grown)
        .map(|synced| match synced {
            Synced::File(path) => Synced::File(path.parent().unwrap().to_path_buf()),
            synced @ (Synced::Chain | Synced::State | Synced::Grown | Synced::Directory(_)) => {
                synced.clone()
            }
        })
        .collect()
}

/// `blocks` blocks above `chain`'s first, each writing one key, with their changes and their
/// finality as an archive authenticates a batch: the last by its justification, every other as
/// an ancestor of the last.
fn batch(chain: &Signed, store: &Store, blocks: u32) -> Vec<(Unfinalized, Finalized)> {
    let mut sdk = InMemoryBackend::<BlakeTwo256>::from((chain.storage(), StateVersion::V1));
    assert_eq!(*sdk.root(), chain.headers[0].state_root);
    let mut headers = vec![chain.headers[0].clone()];
    let mut changes = Vec::new();
    for _ in 0..blocks {
        let parent = headers.last().unwrap();
        let main: StorageCollection =
            vec![(parent.number.to_le_bytes().to_vec(), Some(vec![1; 40]))];
        sdk.insert([(None, main.clone())], StateVersion::V1);
        let header = shukuzo_test_support::history::child(parent, *sdk.root());
        headers.push(header);
        changes.push(main);
    }
    let headers = headers.split_off(1);
    let last = store
        .authority_set()
        .advance(&headers, Some(&chain.justify(headers.last().unwrap())))
        .unwrap()
        .unwrap();
    let mut finalized = vec![last];
    for header in headers.iter().rev().skip(1) {
        let parent = finalized.last().unwrap().parent(header.clone()).unwrap();
        finalized.push(parent);
    }
    finalized.reverse();
    headers
        .into_iter()
        .zip(changes)
        .zip(finalized)
        .map(|((header, main), finalized)| {
            (
                Unfinalized::new(
                    header,
                    main,
                    Vec::new(),
                    StateVersion::V1,
                    crate::Parents::seeded(crate::SeedableRandomState::fixed()),
                ),
                finalized,
            )
        })
        .collect()
}

/// A finality batch is one flushed commit of the chain database whatever its length: two syncs,
/// and no sync of a file or directory. Staging holds each block in an unflushed commit, which
/// syncs nothing: a killed process loses the staged blocks, and the archive stages them again.
#[test]
fn a_finality_batch_syncs_the_chain_database_twice_whatever_its_length() {
    for blocks in [1, SEGMENT_BLOCKS, 2 * SEGMENT_BLOCKS] {
        let mut chain = Signed::new();
        // No file range ends within the batch.
        chain.blocks_per_file = 4096;
        let directory = shukuzo_test_utils::directory::scratch();
        let store = chain.open(directory.path(), None);
        let batch = batch(&chain, &store, blocks);
        let flushed = store.core().writes.flushed.get();
        let (synced, observing) = recorded(&store.core().directory);
        let staged: Vec<_> = batch
            .into_iter()
            .map(|(block, finalized)| {
                let _import = store.import_lock().write();
                let body = shukuzo_test_support::history::empty_body();
                store
                    .stage(
                        crate::Candidate { changes: block, body, version: StateVersion::V0 },
                        &finalized,
                    )
                    .unwrap()
            })
            .collect();
        let staging = core::mem::take(&mut *synced.lock());
        {
            let _import = store.import_lock().write();
            store.finalize(&staged).unwrap();
        }
        drop(observing);
        let finality = core::mem::take(&mut *synced.lock());
        assert_eq!(shape(&staging), [], "staging {blocks} blocks");
        // The first makes the batch's header slot durable, the second makes it the primary one:
        // without it, recovery loses the batch's finalized blocks, bodies, changes,
        // justifications and authority set, and the finalized number regresses.
        assert_eq!(shape(&finality), [Synced::Chain, Synced::Chain], "finalizing {blocks} blocks");
        assert_eq!(store.core().writes.flushed.get(), flushed + 1);
    }
}

/// The database syncs that release storage after publication on this filesystem.
fn maintenance_syncs(directory: &Path) -> &'static [Synced] {
    cfg_select! {
        target_os = "linux" => {
            let mut file = tempfile::tempfile_in(directory).unwrap();
            std::io::Write::write_all(&mut file, &[0; 4096]).unwrap();
            let flags = rustix::fs::FallocateFlags::PUNCH_HOLE | rustix::fs::FallocateFlags::KEEP_SIZE;
            match rustix::fs::fallocate(&file, flags, 0, 4096) {
                Ok(()) => &[Synced::State, Synced::State, Synced::Chain, Synced::Chain],
                Err(rustix::io::Errno::OPNOTSUPP | rustix::io::Errno::NOSYS) => &[],
                Err(error) => panic!("cannot check storage release on the store filesystem: {error}"),
            }
        }
        _ => {
            let _ = directory;
            &[]
        }
    }
}

/// Closing syncs each file once before its record, applies the state, publishes the range,
/// then makes each database's storage release durable where the filesystem supports it.
#[test]
fn closing_a_range_syncs_its_files_and_publishes_before_releasing_storage() {
    let blocks = SEGMENT_BLOCKS;
    let key = |index: u32| [[7; 32].as_slice(), &index.to_be_bytes()].concat();
    let written = |number: u32| -> StorageCollection {
        (0..64).map(|write| (key((number * 64 + write) % 4096), Some(number.encode()))).collect()
    };
    let state = (0..4096).map(|index| (key(index), Some(0_u32.encode())));
    let mut history = History::new(blocks, vec![(None, state.collect())]);
    let store = Arc::clone(&history.store);
    // History's first range holds its first point; the range after it is the one observed.
    for number in blocks..3 * blocks {
        if number == 2 * blocks {
            store.close_all().unwrap();
        }
        let _ = history.commit(written(number), Vec::new());
        let held = history.states.len() - 1;
        let _ = history.states.drain(..held);
    }
    let flushed = (store.core().writes.flushed.get(), store.core().state_writes.flushed.get());
    let (synced, observing) = recorded(&store.core().directory);
    assert_eq!(store.close().unwrap(), Some(2 * blocks..=3 * blocks - 1));
    drop(observing);
    let synced = core::mem::take(&mut *synced.lock());
    let files: Vec<_> = synced.iter().filter(|synced| matches!(synced, Synced::File(_))).collect();
    assert_eq!(
        files.iter().collect::<BTreeSet<_>>().len(),
        files.len(),
        "each file is synced once: {synced:#?}"
    );
    let (file, directory) = (
        |directory: &str| Synced::File(PathBuf::from(directory)),
        |directory: &str| Synced::Directory(PathBuf::from(directory)),
    );
    assert_eq!(
        shape(&synced),
        [
            // The drain writes the generation's two segment files under `pending/`, each synced
            // before the record names it: without it, a power loss leaves a record naming lost
            // bytes.
            file("pending"),
            file("pending"),
            // The generation's node file, synced likewise.
            file("nodes"),
            // The names the segment files and the node file take: without these, the record
            // names files that are gone after a power loss.
            directory(""),
            directory("nodes"),
            // The drain's record of the drained generation, its segment files and its node file:
            // without it, recovery drains the generation again.
            Synced::Chain,
            Synced::Chain,
            // The close applies the range's rows to the state database first: without it, the
            // open applies the range again, as a state database behind its applied range does.
            Synced::State,
            Synced::State,
            // The range's four files, each synced before the record names it.
            file("pending"),
            file("pending"),
            file("pending"),
            file("pending"),
            // Their names in the store's directory.
            directory(""),
            // The record of the closed range: without it, recovery closes the range again.
            Synced::Chain,
            Synced::Chain,
        ]
        .into_iter()
        .chain(maintenance_syncs(&store.core().directory).iter().cloned())
        .collect::<Vec<_>>(),
        "{synced:#?}"
    );
    assert_eq!(
        (
            store.core().writes.flushed.get() - flushed.0,
            store.core().state_writes.flushed.get() - flushed.1
        ),
        (2, 1)
    );
}

#[test]
fn failed_data_sync_and_directory_open_abort_after_their_error() {
    const TEST: &str = "sync::tests::failed_data_sync_and_directory_open_abort_after_their_error";
    const DIRECTORY: &str = "SHUKUZO_TEST_UNOPENABLE_SYNC_DIRECTORY";

    #[expect(
        clippy::disallowed_methods,
        reason = "the re-executed test binary learns its role from the environment, the only channel the test runner leaves it"
    )]
    let role = std::env::var_os(CHILD);
    if let Some(operation) = role {
        log_to_stderr();
        if operation == "data" {
            crate::sync::data(crate::sync::testing::observed, &unsynchronizable(), Path::new(PATH));
        } else {
            assert_eq!(operation, "directory");
            #[expect(
                clippy::disallowed_methods,
                reason = "the re-executed test binary receives the unopenable path through the environment"
            )]
            let path = std::env::var_os(DIRECTORY).unwrap();
            crate::sync::directory(crate::sync::testing::observed, Path::new(&path));
        }
        eprintln!("synchronization returned");
        return;
    }
    let directory = shukuzo_test_utils::directory::scratch();
    let missing = directory.path().join("missing");
    let open_cause = std::fs::File::open(&missing).unwrap_err();
    let data_cause = unsynchronizable().sync_data().unwrap_err();
    for (operation, line) in [
        ("data", format!("ERROR cannot synchronize {PATH}: {data_cause}")),
        (
            "directory",
            format!("ERROR cannot open {} to synchronize it: {open_cause}", missing.display()),
        ),
    ] {
        let output = Command::new(std::env::current_exe().unwrap())
            .args(["--exact", TEST, "--nocapture"])
            .env(CHILD, operation)
            .env(DIRECTORY, &missing)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .output()
            .unwrap();
        let error = String::from_utf8(output.stderr).unwrap();
        assert_eq!(
            std::os::unix::process::ExitStatusExt::signal(&output.status),
            Some(6),
            "{operation}: {}: {error}",
            output.status
        );
        assert_eq!(error.lines().collect::<Vec<_>>(), [line], "{operation}");
    }
    assert!(!missing.exists());
}
