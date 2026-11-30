//! Recovery of native redb commits, immutable kept segments, and logical readers.

use shukuzo_core::merkle::StorageBytes;
mod counts;

use core::num::NonZeroU32;
use core::sync::atomic::{AtomicUsize, Ordering};
use std::path::Path;
use std::sync::Arc;

use rayon::ThreadPoolBuilder;
use sc_client_api::backend::{Backend as _, BlockImportOperation as _};
use shukuzo_core::block::Header;
use shukuzo_core::memory::Charge;
use sp_runtime::traits::BlakeTwo256;
use sp_state_machine::Backend as _;
use sp_storage::well_known_keys::CODE;
use sp_storage::{ChildInfo, StateVersion};

use crate::chain::tests::chain;
use crate::{Store, StoreError, Unfinalized};

/// Blocks after the bootstrap, three before a file boundary: the history crosses it and ends more
/// than the eight-block pruning window of the fault tests past it, so pruning drops the first range.
const BLOCKS: u32 = 12;

/// One block's main or child changes.
type Mutations = Vec<(Vec<u8>, Option<Vec<u8>>)>;

/// A history crossing a file boundary: the bootstrap rows,
/// the headers and each block's changes, and the hard forks finalizing them.
#[derive(Clone)]
pub(crate) struct Recovery {
    pub child: ChildInfo,
    pub bootstrap: Vec<crate::Row>,
    pub headers: Vec<Header>,
    pub changes: Vec<(Mutations, Mutations, StateVersion)>,
    pub chain: Arc<crate::chain::Request>,
    /// Each header's finality, folded once over the hard forks.
    pub finalized: Vec<crate::finality::Finalized>,
}

impl Recovery {
    pub(crate) fn new() -> Self {
        static RECOVERY: std::sync::LazyLock<Recovery> =
            std::sync::LazyLock::new(|| Recovery::with_blocks_per_file(64));
        RECOVERY.clone()
    }

    pub(crate) fn with_blocks_per_file(blocks_per_file: u32) -> Self {
        let first = blocks_per_file - 3;
        let child = ChildInfo::new_default(b"child");
        let mut sdk = sp_state_machine::new_in_mem::<BlakeTwo256>();
        sdk.insert(
            vec![
                (
                    None,
                    vec![
                        (
                            CODE.to_vec(),
                            Some(
                                chain(&[shukuzo_test_support::spec::small_genesis()])
                                    .code()
                                    .blob()
                                    .to_vec(),
                            ),
                        ),
                        (b"short".to_vec(), Some(vec![1; 64])),
                    ],
                ),
                (Some(child.clone()), vec![(b"key".to_vec(), Some(vec![3; 64]))]),
            ],
            StateVersion::V0,
        );
        let mut bootstrap = sdk
            .pairs(Default::default())
            .unwrap()
            .map(|row| {
                let (key, value) = row.unwrap();
                crate::Row { child: None, key, value: StorageBytes::inline(value) }
            })
            .collect::<Vec<_>>();
        bootstrap.push(crate::Row {
            child: Some(child.clone()),
            key: b"key".to_vec(),
            value: StorageBytes::inline(sdk.child_storage(&child, b"key").unwrap().unwrap()),
        });
        let mut headers =
            vec![shukuzo_test_support::history::header(first, sp_core::H256::zero(), *sdk.root())];
        let mut changes = Vec::new();
        for index in 0..BLOCKS {
            let version = if index % 2 == 0 { StateVersion::V1 } else { StateVersion::V0 };
            let top = vec![
                (b"short".to_vec(), Some(vec![index as u8; 64])),
                (index.to_be_bytes().to_vec(), (index % 3 != 0).then(|| vec![2; 40])),
            ];
            let children = vec![(b"key".to_vec(), (index % 2 == 0).then(|| vec![index as u8; 80]))];
            sdk.insert(vec![(None, top.clone()), (Some(child.clone()), children.clone())], version);
            headers
                .push(shukuzo_test_support::history::child(headers.last().unwrap(), *sdk.root()));
            changes.push((top, children, version));
        }
        // reason: every block's hard fork restates the one set, so the client finalizes each under
        // the set its configured hard fork declares, and the store's fold adopts each without a
        // justification.
        let hard_forks: Vec<_> = headers
            .iter()
            .map(|header| shukuzo_test_support::spec::fork(0, (header.hash(), header.number)))
            .collect();
        let chain =
            Arc::new(crate::chain::tests::chain_with_blocks_per_file(&hard_forks, blocks_per_file));
        let mut authorities = chain.authority_set();
        let finalized = headers
            .iter()
            .map(|header| {
                authorities.advance(core::slice::from_ref(header), None).unwrap().unwrap()
            })
            .collect();
        Self { child, bootstrap, headers, changes, chain, finalized }
    }

    fn open(&self, path: &Path) -> Result<Arc<Store>, StoreError> {
        self.open_pruned(path, None)
    }

    fn open_pruned(
        &self,
        path: &Path,
        blocks: Option<NonZeroU32>,
    ) -> Result<Arc<Store>, StoreError> {
        Store::open(
            path,
            Arc::clone(&self.chain),
            Vec::new(),
            Some(crate::pruning::Pruning { states: blocks, blocks }),
            crate::Resources {
                hasher: crate::SeedableRandomState::fixed(),
                pools: crate::Pools {
                    state: Arc::new(ThreadPoolBuilder::new().num_threads(1).build().unwrap()),
                    closing: Arc::new(ThreadPoolBuilder::new().num_threads(1).build().unwrap()),
                    sync: crate::sync::testing::observed,
                },
                budgets: crate::Budgets {
                    cache_bytes: 64 << 20,
                    open_files: crate::store::tests::OPEN_FILES,
                },
            },
            None,
            &crate::testing::RANDOMNESS,
        )
    }

    /// Closes every pending file range, as an import does after each block.
    pub(crate) fn settle(store: &Store) -> Result<(), StoreError> {
        while {
            let _closing = store.import_lock().upgradable_read();
            store.close()?
        }
        .is_some()
        {}
        Ok(())
    }

    pub(crate) fn bootstrap(&self, store: &Store) -> Result<(), StoreError> {
        let _ = {
            let _import = store.import_lock().write();
            store.bootstrap(self.bootstrap.iter().cloned().map(Ok), &self.finalized[0], None)
        }?;
        Self::settle(store)
    }

    /// Commits block index `index + 1`, then closes as an import does.
    pub(crate) fn step(&self, store: &Store, index: usize) -> Result<(), StoreError> {
        self.commit(store, index)?;
        Self::settle(store)
    }

    /// Imports block index `index + 1` through the SDK client's operations, with an auxiliary
    /// write keyed by its hash, then finalizes it at its hard fork in a second operation, then
    /// closes as an import does. Its changes must use the state version of the code the block
    /// executes with.
    pub(crate) fn operate(&self, store: &Store, index: usize) -> Result<(), StoreError> {
        self.operate_open(store, index)?;
        Self::settle(store)
    }

    fn operate_open(&self, store: &Store, index: usize) -> Result<(), StoreError> {
        let (top, children, version) = &self.changes[index];
        let header = &self.headers[index + 1];
        {
            let _import = store.import_lock().write();
            let mut operation = store.begin_operation()?;
            store.begin_state_operation(&mut operation, header.parent_hash)?;
            crate::store::backend::tests::update_storage(
                &mut operation,
                top.clone(),
                vec![(self.child.storage_key().to_vec(), children.clone())],
                *version,
            )?;
            operation.set_block_data(
                header.clone(),
                Some(Vec::new()),
                None,
                None,
                sc_client_api::backend::NewBlockState::Best,
            )?;
            operation.insert_aux([(header.hash().0.to_vec(), Some(b"imported".to_vec()))])?;
            store.commit_operation(operation)?;
            let mut operation = store.begin_operation()?;
            operation.mark_finalized(header.hash(), None)?;
            store.commit_operation(operation)?;
        }
        Ok(())
    }

    /// Commits block index `index + 1`.
    fn commit(&self, store: &Store, index: usize) -> Result<(), StoreError> {
        let (top, children, version) = &self.changes[index];
        let _import = store.import_lock().write();
        let _ = store.commit(
            crate::Candidate {
                changes: Unfinalized::new(
                    self.headers[index + 1].clone(),
                    top.clone(),
                    vec![(self.child.storage_key().to_vec(), children.clone())],
                    *version,
                    crate::Parents::seeded(crate::SeedableRandomState::fixed()),
                ),
                body: shukuzo_test_support::history::empty_body(),
                version: StateVersion::V0,
            },
            &self.finalized[index + 1],
        )?;
        Ok(())
    }

    /// Every main and child pair of `state`.
    fn pairs(
        &self,
        state: &crate::BlockTrie<crate::state::FlatStorage>,
    ) -> Vec<(Option<ChildInfo>, Vec<u8>, Vec<u8>)> {
        let unbounded = (core::ops::Bound::Unbounded, core::ops::Bound::Unbounded);
        let main = state.flat().owned_rows(None, &unbounded).unwrap().map(|row| (None, row));
        let child = state
            .flat()
            .owned_rows(Some(&self.child), &unbounded)
            .unwrap()
            .map(|row| (Some(self.child.clone()), row));
        main.map(|(child, row)| {
            let (key, value) = {
                let (key, value) = row.unwrap();
                (key, value.bytes)
            };
            (child, key, value)
        })
        .chain(child.map(|(child, row)| {
            let (key, value) = {
                let (key, value) = row.unwrap();
                (key, value.bytes)
            };
            (child, key, value)
        }))
        .collect()
    }

    /// Imports the blocks after `head` through block index `to`, closing as an import does.
    fn import(&self, store: &Store, head: usize, to: usize, mut each: impl FnMut(&Store, usize)) {
        for index in head..to {
            self.step(store, index).unwrap();
            each(store, index + 1);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use core::task::{Context, Poll, Waker};
    use core::time::Duration;
    use std::collections::{BTreeMap, BTreeSet};
    use std::io::{self, BufRead as _, Write as _};

    use redb::{ReadableDatabase as _, ReadableTable as _};
    use sc_client_api::backend::AuxStore;
    use shukuzo_core::merkle::Entry;

    use crate::ErrorKind;
    use crate::file::Kind;
    use crate::store::tests::finalization::snapshot;

    /// Import commits into the next file range while the complete one awaits closing and while it
    /// closes on another thread; the store then equals one that closed each range before continuing.
    #[test]
    #[expect(clippy::disallowed_methods, reason = "the test owns the closing thread")]
    fn closing_overlaps_import() {
        let recovery = Recovery::new();
        let blocks = recovery.changes.len();
        let sequential = shukuzo_test_utils::directory::scratch();
        let expected = recovery.open(sequential.path()).unwrap();
        recovery.bootstrap(&expected).unwrap();
        recovery.import(&expected, 0, blocks, |_, _| {});

        let overlapped = shukuzo_test_utils::directory::scratch();
        let store = recovery.open(overlapped.path()).unwrap();
        recovery.bootstrap(&store).unwrap();
        let end = store.chain().blocks_per_file() - 1;
        // reason: block index `due` commits the file range's last block.
        let due = (end - recovery.headers[0].number - 1) as usize;
        recovery.import(&store, 0, due, |_, _| {});
        recovery.commit(&store, due).unwrap();
        assert_eq!(store.boundary().unwrap(), Some(end..=end));
        for index in due + 1..due + 4 {
            recovery.commit(&store, index).unwrap();
        }
        let held = store.state().unwrap();
        let read = recovery.pairs(&held);
        let closing = {
            let store = Arc::clone(&store);
            std::thread::spawn(move || store.close())
        };
        for index in due + 4..blocks {
            recovery.commit(&store, index).unwrap();
        }
        assert_eq!(closing.join().unwrap().unwrap(), Some(end..=end));
        assert_eq!(store.boundary().unwrap(), None);
        assert_eq!(recovery.pairs(&held), read);
        drop(held);
        let pairs = |store: &Store| recovery.pairs(&store.state().unwrap());
        assert_eq!(snapshot(&store), snapshot(&expected));
        assert_eq!(pairs(&store), pairs(&expected));
        drop((store, expected));
        let store = recovery.open(overlapped.path()).unwrap();
        let expected = recovery.open(sequential.path()).unwrap();
        assert_eq!(snapshot(&store), snapshot(&expected));
        assert_eq!(pairs(&store), pairs(&expected));
    }

    /// A drain cannot keep a head to install before owning the finalization serializer.
    #[test]
    #[expect(
        clippy::disallowed_methods,
        reason = "the test owns the closing thread and the deadline for its completed file write"
    )]
    fn drain_clones_published_under_writing() {
        let recovery = Recovery::new();
        let directory = shukuzo_test_utils::directory::scratch();
        let store = recovery.open(directory.path()).unwrap();
        recovery.bootstrap(&store).unwrap();
        let now = std::time::Instant::now();
        recovery.step(&store, 0).unwrap();
        recovery.commit(&store, 1).unwrap();
        let writing = store.core.writing.lock();
        let published = store.core.published.load_full();
        let owners = Arc::strong_count(&published.published.generations);
        let files = || {
            std::fs::read_dir(&store.core.directory)
                .unwrap()
                .map(|entry| entry.unwrap().file_name())
                .filter(|name| name.len() == 64)
                .collect::<BTreeSet<_>>()
        };
        let before = files();
        let closing = {
            let store = Arc::clone(&store);
            std::thread::spawn(move || store.close())
        };
        // reason: persist names the completed file before drain takes writing; holding writing
        // therefore exposes exactly the interval in which a premature Published clone is stale.
        let deadline = now + Duration::from_secs(30);
        let mut written = files();
        while written == before && std::time::Instant::now() < deadline {
            std::thread::sleep(Duration::from_millis(1));
            written = files();
        }
        let observed = Arc::strong_count(&published.published.generations);
        drop(writing);
        let closed = closing.join().unwrap();
        assert_ne!(written, before, "drain did not finish its file: {closed:?}");
        assert_eq!(
            observed, owners,
            "Published generations owners while writing was held: before={owners}, after file write={observed}"
        );
        let _ = closed.unwrap();
        recovery.commit(&store, 2).unwrap();
        assert_eq!(
            store.core.published.load().published.merkle.root(),
            recovery.headers[3].state_root
        );
    }

    /// Pruning, like range publication or index derivation, that arrives while a closing
    /// runs waits for the closing without holding the import lock, so a block import completes.
    #[test]
    #[expect(
        clippy::disallowed_methods,
        reason = "the test owns a pruning thread blocked on closing while the importing thread checks its lock"
    )]
    fn waiting_for_closing_leaves_import_free() {
        let recovery = Recovery::new();
        let directory = shukuzo_test_utils::directory::scratch();
        let store = recovery.open(directory.path()).unwrap();
        recovery.bootstrap(&store).unwrap();
        let closing = store.closing.lock();
        let started = Arc::new(std::sync::Barrier::new(2));
        let pruning = {
            let store = Arc::clone(&store);
            let started = Arc::clone(&started);
            std::thread::spawn(move || {
                let _ = started.wait();
                store.prune()
            })
        };
        let _ = started.wait();
        // reason: the deadline bounds the wait for an import lock that a pruning waiting for the
        // closing would hold until the closing ends.
        let import = store.import_lock().try_write_for(Duration::from_secs(10));
        assert!(import.is_some());
        drop(import);
        recovery.commit(&store, 0).unwrap();
        drop(closing);
        let _ = pruning.join().unwrap().unwrap();
    }
    #[test]
    fn each_finality_batch_flushes() {
        let recovery = Recovery::new();
        let last = recovery.changes.len();
        let reference = shukuzo_test_utils::directory::scratch();
        let _observing = crate::sync::testing::observe(reference.path(), Arc::new(|_, _, _| {}));
        let store = recovery.open(reference.path()).unwrap();
        recovery.bootstrap(&store).unwrap();
        let mut expected = BTreeMap::from([(0, snapshot(&store))]);
        recovery.import(&store, 0, last, |store, index| {
            let _ = expected.insert(index, snapshot(store));
        });
        drop(store);
        let image = shukuzo_test_utils::directory::scratch();
        let image = image.path().join("store");
        shukuzo_test_utils::directory::copy(reference.path(), &image);
        assert_eq!(snapshot(&recovery.open(&image).unwrap()), expected[&last]);

        let directory = shukuzo_test_utils::directory::scratch();
        let power = crate::store::tests::PowerLoss::new(directory.path());
        let live = recovery.open(directory.path()).unwrap();
        recovery.bootstrap(&live).unwrap();
        recover(&recovery, &power, 0, &expected);
        recovery.import(&live, 0, last, |_, index| {
            recover(&recovery, &power, index, &expected);
        });
    }

    /// Reopens only the synchronized bytes at a completed batch, with and without torn
    /// unpublished output. The still-open store has had no opportunity to flush on drop.
    fn recover(
        recovery: &Recovery,
        power: &crate::store::tests::PowerLoss,
        completed: usize,
        expected: &BTreeMap<usize, Vec<Vec<u8>>>,
    ) {
        let first = recovery.headers[0].number as usize;
        let last = recovery.changes.len();
        for end in [None, Some(0_u8), Some(0xA5)] {
            let image = shukuzo_test_utils::directory::scratch();
            power.restore_stable(image.path());
            let _observing = crate::sync::testing::observe(image.path(), Arc::new(|_, _, _| {}));
            let pending = image.path().join("pending");
            let unwritten = pending.join("interrupted-native-output");
            if let Some(byte) = end {
                std::fs::create_dir_all(&pending).unwrap();
                std::fs::write(&unwritten, [byte; 4096]).unwrap();
            }
            let store = recovery.open(image.path()).unwrap();
            assert!(!unwritten.exists());
            Recovery::settle(&store).unwrap();
            let head = store.head().unwrap().0 as usize - first;
            assert_eq!(head, completed, "completed finality regressed");
            assert_eq!(snapshot(&store), expected[&head], "batch {completed}, end {end:?}");
            recovery.import(&store, head, last, |_, _| {});
            assert_eq!(snapshot(&store), expected[&last], "batch {completed}, end {end:?}");
        }
    }

    fn files(store: &Store) -> Vec<((Kind, u32), crate::file::Record)> {
        store
            .core
            .db
            .begin_read()
            .unwrap()
            .open_table(crate::store::FILES)
            .unwrap()
            .iter()
            .unwrap()
            .map(|row| {
                let (key, value) = row.unwrap();
                (key.value(), value.value())
            })
            .collect()
    }

    fn immutable(directory: &Path) -> BTreeMap<String, Vec<u8>> {
        std::fs::read_dir(directory)
            .unwrap()
            .filter_map(|entry| {
                let entry = entry.unwrap();
                let name = entry.file_name().into_string().unwrap();
                if name.len() == 64 && name.bytes().all(|byte| byte.is_ascii_hexdigit()) {
                    Some((name, std::fs::read(entry.path()).unwrap()))
                } else {
                    None
                }
            })
            .collect()
    }

    #[test]
    fn native_recovery_replays_latest_values_without_rewriting_files() {
        let recovery = Recovery::new();
        let directory = shukuzo_test_utils::directory::scratch();
        let store = recovery.open(directory.path()).unwrap();
        recovery.bootstrap(&store).unwrap();
        recovery.import(&store, 0, recovery.changes.len(), |_, _| {});
        let expected = snapshot(&store);
        let pairs = recovery.pairs(&store.state().unwrap());
        drop(store);
        let before = immutable(directory.path());
        let store = recovery.open(directory.path()).unwrap();
        assert_eq!(snapshot(&store), expected);
        assert_eq!(recovery.pairs(&store.state().unwrap()), pairs);
        drop(store);
        assert_eq!(immutable(directory.path()), before);
    }

    #[test]
    fn uncommitted_changes_are_invisible_and_retryable() {
        let recovery = Recovery::new();
        let directory = shukuzo_test_utils::directory::scratch();
        let store = recovery.open(directory.path()).unwrap();
        recovery.bootstrap(&store).unwrap();
        recovery.import(&store, 0, 1, |_, _| {});
        let before = snapshot(&store);
        let header = &recovery.headers[2];
        let write = store.core.db.begin_write().unwrap();
        let _ = write
            .open_table(crate::changes::CHANGES)
            .unwrap()
            .insert(
                crate::block::Key { number: header.number, hash: header.hash().0 },
                Some(&[255_u8][..]),
            )
            .unwrap();
        assert_eq!(snapshot(&store), before);
        drop(write);
        assert_eq!(snapshot(&store), before);
        recovery.import(&store, 1, recovery.changes.len(), |_, _| {});
        let expected = snapshot(&store);
        drop(store);
        let store = recovery.open(directory.path()).unwrap();
        assert_eq!(snapshot(&store), expected);
    }

    #[test]
    fn malformed_committed_changes_refuse_recovery_without_repair() {
        let recovery = Recovery::new();
        let directory = shukuzo_test_utils::directory::scratch();
        let store = recovery.open(directory.path()).unwrap();
        recovery.bootstrap(&store).unwrap();
        recovery.import(&store, 0, recovery.changes.len(), |_, _| {});
        let read = store.core.db.begin_read().unwrap();
        let key =
            read.open_table(crate::changes::CHANGES).unwrap().last().unwrap().unwrap().0.value();
        drop(read);
        let malformed = zstd::bulk::compress(
            &[0_u8, 0, 0, 0, 0, 0, 3, 255, 255, 255, 255],
            zstd::DEFAULT_COMPRESSION_LEVEL,
        )
        .unwrap();
        let write = store.core.db.begin_write().unwrap();
        let _ = write
            .open_table(crate::changes::CHANGES)
            .unwrap()
            .insert(key, Some(malformed.as_slice()))
            .unwrap();
        store.commit_flushed(write, store.core.facts()).unwrap();
        drop(store);
        for _ in 0..2 {
            let error = recovery.open(directory.path()).err().unwrap();
            assert_eq!(error.kind(), ErrorKind::Source);
            assert!(matches!(error, StoreError::Decode(_)), "{error:?}");
            let db = redb::Database::open(directory.path().join("store.redb")).unwrap();
            let read = db.begin_read().unwrap();
            assert_eq!(
                read.open_table(crate::changes::CHANGES)
                    .unwrap()
                    .get(key)
                    .unwrap()
                    .unwrap()
                    .value(),
                Some(malformed.as_slice())
            );
        }
    }

    #[test]
    fn native_kept_file_damage_is_repeatably_refused() {
        let recovery = Recovery::new();
        let directory = shukuzo_test_utils::directory::scratch();
        let store = recovery.open(directory.path()).unwrap();
        recovery.bootstrap(&store).unwrap();
        recovery.import(&store, 0, recovery.changes.len(), |_, _| {});
        let files = files(&store);
        assert_ne!(files, []);
        let scan = |store: &Arc<Store>, kind: &Kind, from| -> Result<(), StoreError> {
            let pin = store.pin(kind, from)?;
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
        for ((kind, from), _) in &files {
            scan(&store, kind, *from).unwrap();
        }
        drop(store);
        for ((kind, from), crate::file::Record { file, .. }) in files {
            for damage in 0..5 {
                let image = shukuzo_test_utils::directory::scratch();
                let path = image.path().join("store");
                shukuzo_test_utils::directory::copy(directory.path(), &path);
                let input = path.join(file.name());
                let mut bytes = std::fs::read(&input).unwrap();
                match damage {
                    0 => std::fs::remove_file(&input).unwrap(),
                    1 => {
                        let _ = bytes.pop();
                        std::fs::write(&input, &bytes).unwrap();
                    }
                    2 => {
                        bytes[0] ^= 1;
                        std::fs::write(&input, &bytes).unwrap();
                    }
                    3 => {
                        std::fs::remove_file(&input).unwrap();
                        std::fs::create_dir(&input).unwrap();
                    }
                    _ => {
                        *bytes.last_mut().unwrap() ^= 1;
                        std::fs::write(&input, &bytes).unwrap();
                    }
                }
                let mut previous = None;
                for _ in 0..2 {
                    let error = recovery
                        .open(&path)
                        .and_then(|store| scan(&store, &kind, from))
                        .err()
                        .unwrap();
                    assert_eq!(error.kind(), ErrorKind::Backend, "{error:?}");
                    if damage == 4 {
                        assert_eq!(error.file(), Some(file));
                    }
                    let diagnostic = format!("{error:?}");
                    if let Some(previous) = previous.replace(diagnostic.clone()) {
                        assert_eq!(diagnostic, previous);
                    }
                    match damage {
                        0 => assert!(!input.exists()),
                        3 => assert!(input.is_dir()),
                        _ => assert_eq!(std::fs::read(&input).unwrap(), bytes),
                    }
                }
            }
        }
    }

    /// An orderly stop refuses only a commit that would wait for closing: a commit the generation
    /// queue admits completes, and one that would wait returns the stop.
    #[test]
    fn an_orderly_stop_refuses_only_commits_that_would_wait() {
        let recovery = Recovery::new();
        let directory = shukuzo_test_utils::directory::scratch();
        let store = recovery.open(directory.path()).unwrap();
        recovery.bootstrap(&store).unwrap();
        let _ = store.end(crate::End::Stopping(crate::Cause::Interrupt));
        for index in 0..2 {
            recovery.commit(&store, index).unwrap();
            // reason: early freezing fills the real generation queue without hundreds of empty commits.
            store.overlay.write().active = None;
        }
        assert!(!store.overlay.read().admitted(1).unwrap());
        let refused = recovery.commit(&store, 2).unwrap_err();
        assert_eq!(
            (refused.kind(), shukuzo_core::error::report(&refused)),
            (ErrorKind::Ended, "the node is stopping: interrupt".to_owned())
        );
    }

    #[test]
    fn terminal_closing_failure_fails_waiting_commits() {
        let recovery = Recovery::new();
        let directory = shukuzo_test_utils::directory::scratch();
        let store = recovery.open(directory.path()).unwrap();
        recovery.bootstrap(&store).unwrap();
        for index in 0..2 {
            recovery.commit(&store, index).unwrap();
            // reason: early freezing fills the real generation queue without hundreds of empty commits.
            store.overlay.write().active = None;
        }
        assert!(!store.overlay.read().admitted(1).unwrap());
        let head = store.head();
        let changed = store.changed().unwrap();
        // A file where closing stages its outputs fails this closing.
        let pending = store.core.directory.join("pending");
        if pending.is_dir() {
            std::fs::remove_dir(&pending).unwrap();
        }
        std::fs::write(&pending, b"closing obstruction").unwrap();
        let closing = store.close().unwrap_err();
        assert_eq!(closing.kind(), ErrorKind::Backend);
        std::fs::remove_file(&pending).unwrap();
        let mut changed = changed;
        let Poll::Ready(Err(woken)) = Future::poll(
            core::pin::Pin::new(&mut changed),
            &mut Context::from_waker(Waker::noop()),
        ) else {
            panic!("terminal closing failure must wake waiting commits with it");
        };
        let StoreError::ProgressClosed(failure) = &closing else {
            panic!("closing failed without ending the store's progress: {closing}")
        };
        assert!(matches!(&woken, StoreError::ProgressClosed(woken) if Arc::ptr_eq(woken, failure)));
        let commit = recovery.commit(&store, 2).unwrap_err();
        assert_eq!(commit.kind(), closing.kind());
        assert_eq!(commit.file(), closing.file());
        assert!(
            matches!(&commit, StoreError::ProgressClosed(ended) if Arc::ptr_eq(ended, failure))
        );
        assert_eq!(shukuzo_core::error::report(&commit), shukuzo_core::error::report(&closing));
        assert_eq!(store.head(), head);
        Store::close_all(&store).unwrap();
        assert!(store.overlay.read().admitted(1).unwrap());
        assert!(store.admit(1, &mut None).is_err(), "a stopped worker cannot resume commits");
    }

    #[test]
    fn drain_preserves_readers() {
        let recovery = Recovery::new();
        let directory = shukuzo_test_utils::directory::scratch();
        let store = recovery.open(directory.path()).unwrap();
        recovery.bootstrap(&store).unwrap();
        for index in 0..2 {
            recovery.commit(&store, index).unwrap();
        }
        let held = store.state().unwrap();
        let expected = recovery.pairs(&held);
        let before = snapshot(&store);
        let crate::store::LiveGeneration { ordinal, blocks, generation } =
            store.overlay.read().frozen().unwrap();
        let write = store.core.state.begin_write().unwrap();
        let _ = write
            .open_table(crate::state::STATE)
            .unwrap()
            .insert(
                b"short".as_slice(),
                crate::state::flat::Row::at(
                    Some(StorageBytes::inline(b"uncommitted".as_slice())),
                    0,
                ),
            )
            .unwrap();
        assert_eq!(snapshot(&store), before);
        assert_eq!(recovery.pairs(&held), expected);
        drop(write);
        assert_eq!(snapshot(&store), before);

        let closing = store.closing.lock();
        let crate::store::LiveGeneration { ordinal: same, blocks: range, generation: retained } =
            store.overlay.read().frozen().unwrap();
        assert_eq!((same, range), (ordinal, blocks.clone()));
        assert!(Arc::ptr_eq(&generation, &retained));
        assert!(store.drain(&closing, None).unwrap());
        assert_eq!(recovery.pairs(&held), expected);
        assert_eq!(recovery.pairs(&store.state().unwrap()), expected);
        let read = store.core.db.begin_read().unwrap();
        assert_eq!(
            read.open_table(crate::store::DRAINED).unwrap().get(()).unwrap().unwrap().value().0,
            *blocks.end()
        );
        assert!(
            read.open_table(crate::changes::CHANGES)
                .unwrap()
                .range(..=crate::block::Key { number: *blocks.end(), hash: [u8::MAX; 32] })
                .unwrap()
                .next()
                .is_none()
        );
        drop(read);
        drop(closing);
        drop(held);
        drop(retained);
        drop(generation);
        drop(store);
        let store = recovery.open(directory.path()).unwrap();
        assert_eq!(recovery.pairs(&store.state().unwrap()), expected);
    }

    #[test]
    fn held_state_never_stops_finality_commits() {
        let recovery = Recovery::new();
        let directory = shukuzo_test_utils::directory::scratch();
        let store = recovery.open(directory.path()).unwrap();
        recovery.bootstrap(&store).unwrap();
        let mut held = None;
        for index in 0..5 {
            assert!(
                store.overlay.read().admitted(1).unwrap(),
                "finality commit {index} waits for no unread State"
            );
            recovery.commit(&store, index).unwrap();
            // reason: early freezing gives each commit its own generation without 32 commits each.
            store.overlay.write().active = None;
            // An unread State owns the publication its reads load, and with it every generation
            // that publication lists, cleared or not.
            let _ = held
                .get_or_insert_with(|| (store.state().unwrap(), store.core.published.load_full()));
            if index > 0 {
                // The drain stays one generation behind finality, as a closing task does.
                assert!(store.drain(&store.closing.lock(), None).unwrap());
            }
        }
        drop(held);
    }

    #[test]
    fn drain_keeps_canonical_merkle_boundaries() {
        let recovery = Recovery::new();
        let directory = shukuzo_test_utils::directory::scratch();
        let store = recovery.open(directory.path()).unwrap();
        recovery.bootstrap(&store).unwrap();
        let mut drained = recovery.headers[0].number;
        for index in 0..5 {
            recovery.commit(&store, index).unwrap();
            let closing = store.closing.lock();
            while store.drain(&closing, None).unwrap() {
                let read = store.core.db.begin_read().unwrap();
                drained = read
                    .open_table(crate::store::DRAINED)
                    .unwrap()
                    .get(())
                    .unwrap()
                    .unwrap()
                    .value()
                    .0;
                let rows = read
                    .open_table(crate::store::MERKLE)
                    .unwrap()
                    .iter()
                    .unwrap()
                    .map(|row| {
                        let (key, value) = row.unwrap();
                        let StorageBytes { hashed, bytes } = value.value();
                        shukuzo_core::merkle::Row {
                            entry: Entry::of(key.value()).into_owned(),
                            value: StorageBytes { hashed, bytes: bytes.to_vec() },
                        }
                    })
                    .collect();
                let merkle = shukuzo_core::merkle::MerkleValues::new(rows).unwrap();
                let expected =
                    recovery.headers.iter().find(|header| header.number == drained).unwrap();
                assert_eq!(merkle.root(), expected.state_root);
            }
        }
        assert!(drained > recovery.headers[0].number);
        let expected = recovery.pairs(&store.state().unwrap());
        drop(store);
        let store = recovery.open(directory.path()).unwrap();
        assert_eq!(recovery.pairs(&store.state().unwrap()), expected);
    }

    fn collect(rows: &mut crate::import::cursor::Rows) -> Vec<crate::file::Row> {
        let mut output = Vec::new();
        while let Some(page) = rows.read_with(&mut Charge::default(), &|_| Ok(()), None).unwrap() {
            output.extend(page);
        }
        output
    }

    #[test]
    fn logical_cursor_keeps_its_position_across_drain_and_closing() {
        let recovery = Recovery::new();
        let directory = shukuzo_test_utils::directory::scratch();
        let store = Store::open(
            directory.path(),
            Arc::clone(&recovery.chain),
            Vec::new(),
            Some(crate::pruning::Pruning {
                states: NonZeroU32::new(2),
                blocks: NonZeroU32::new(2),
            }),
            crate::Resources {
                hasher: crate::SeedableRandomState::fixed(),
                pools: crate::Pools {
                    state: Arc::new(ThreadPoolBuilder::new().num_threads(1).build().unwrap()),
                    closing: Arc::new(ThreadPoolBuilder::new().num_threads(1).build().unwrap()),
                    sync: crate::sync::testing::observed,
                },
                budgets: crate::Budgets {
                    cache_bytes: 64 << 20,
                    open_files: crate::store::tests::OPEN_FILES,
                },
            },
            None,
            &crate::testing::RANDOMNESS,
        )
        .unwrap();
        recovery.bootstrap(&store).unwrap();
        for index in 0..2 {
            recovery.commit(&store, index).unwrap();
            if index == 0 {
                Recovery::settle(&store).unwrap();
            }
        }
        let entry = Entry::Child(recovery.child.storage_key().into());
        let kind = Kind::Storage(crate::file::Storage::Changes(entry.clone()));
        let blocks = recovery.headers[1].number..=recovery.headers[2].number;
        let history = store
            .history(
                &recovery.finalized[2],
                &[crate::import::Requested {
                    entries: Some(BTreeSet::from([entry])),
                    blocks: blocks.clone(),
                }],
                None,
            )
            .unwrap();
        let mut reference = history.scan(&kind, blocks.clone(), 0).unwrap();
        let expected = collect(&mut reference);
        assert_eq!(expected.len(), 2);
        assert_eq!(
            expected.iter().map(|row| row.block).collect::<Vec<_>>(),
            blocks.clone().collect::<Vec<_>>()
        );
        let mut rows = history.scan(&kind, blocks.clone(), 0).unwrap();
        rows.restrict_prefix(b"key".to_vec()).unwrap();
        let refused =
            rows.read_with(&mut Charge::default(), &|_| Err(StoreError::InsufficientMemory), None);
        assert_eq!(refused.unwrap_err().kind(), ErrorKind::Exhausted);
        let mut actual =
            rows.read_with(&mut Charge::default(), &|_| Ok(()), None).unwrap().unwrap();
        assert_eq!(actual, expected[..actual.len()]);
        assert!(actual.len() < expected.len(), "the loaded generation yields one logical row");
        let error = rows.restrict_prefix(b"key".to_vec()).unwrap_err();
        assert_eq!(error.kind(), ErrorKind::Request);
        for index in 2..5 {
            recovery.commit(&store, index).unwrap();
        }
        Recovery::settle(&store).unwrap();
        let _ = store.prune().unwrap();
        let published = store.core.published.load_full();
        let kept = crate::prune::window(&store, &published.published).unwrap();
        assert!(*kept.start() > *blocks.end(), "public pruning window advances");
        assert_eq!(store.core.leased(), None, "the cursor keeps sources without a lease");
        assert!(*kept.end() > *blocks.end());
        drop(published);
        drop(store);
        actual.extend(collect(&mut rows));
        assert_eq!(actual, expected);
        assert!(rows.read_with(&mut Charge::default(), &|_| Ok(()), None).unwrap().is_none());
        assert!(rows.reads().next().is_none(), "the cursor retains its originally open rows");
        assert_eq!(
            history.scan(&kind, *blocks.end()..=*blocks.start(), 0).err().unwrap().kind(),
            ErrorKind::Request
        );
        assert_eq!(
            history
                .scan(&kind, *blocks.start()..=recovery.headers[3].number, 0)
                .err()
                .unwrap()
                .kind(),
            ErrorKind::Unavailable
        );
        let mut absent = history.scan(&kind, blocks, 0).unwrap();
        absent.restrict_prefix(b"missing".to_vec()).unwrap();
        assert_eq!(collect(&mut absent), []);
    }

    #[test]
    fn closing_drains_the_next_generation_without_another_commit() {
        let recovery = Recovery::new();
        let directory = shukuzo_test_utils::directory::scratch();
        let store = recovery.open(directory.path()).unwrap();
        recovery.bootstrap(&store).unwrap();
        recovery.commit(&store, 0).unwrap();
        store.close_all().unwrap();
        for index in 1..=2 {
            recovery.commit(&store, index).unwrap();
            store.overlay.write().active = None;
        }
        let head = store.head();
        let closed = store.close().unwrap().unwrap();
        assert_eq!(*closed.end(), recovery.headers[2].number);
        assert!(store.overlay.read().frozen().is_some());
        assert_eq!(store.close().unwrap(), None);
        assert!(store.overlay.read().frozen().is_none());
        assert_eq!(store.core.published.load().published.drained, recovery.headers[3].number);
        assert_eq!(store.head(), head);
    }

    /// A closing probes the drain only for a finalized head it has not probed: a generation frozen
    /// under an unchanged head waits for the next one.
    #[test]
    fn closing_drains_only_under_a_new_finalized_head() {
        let recovery = Recovery::new();
        let directory = shukuzo_test_utils::directory::scratch();
        let store = recovery.open(directory.path()).unwrap();
        recovery.bootstrap(&store).unwrap();
        for index in 0..=1 {
            recovery.commit(&store, index).unwrap();
        }
        store.close_all().unwrap();
        recovery.commit(&store, 2).unwrap();
        assert_eq!(store.close().unwrap(), None);
        let drained = store.core.published.load().published.drained;
        store.overlay.write().active = None;
        assert_eq!(store.close().unwrap(), None);
        assert_eq!(store.core.published.load().published.drained, drained);
        assert!(store.overlay.read().frozen().is_some());
        recovery.commit(&store, 3).unwrap();
        assert_eq!(store.close().unwrap(), None);
        assert_eq!(store.core.published.load().published.drained, recovery.headers[3].number);
    }

    /// Appending a proof to an open finalized row wakes listeners after it is flushed.
    #[test]
    fn appended_justification_notifies_listeners() {
        let recovery = Recovery::new();
        let directory = shukuzo_test_utils::directory::scratch();
        let store = recovery.open(directory.path()).unwrap();
        recovery.bootstrap(&store).unwrap();
        recovery.operate_open(&store, 0).unwrap();
        let changed = store.progress.probe();
        store
            .append_justification(
                recovery.headers[1].hash(),
                (sp_consensus_grandpa::GRANDPA_ENGINE_ID, b"justification".to_vec()),
            )
            .unwrap();
        assert!(changed.discard(), "appended justification did not notify listeners");
    }

    /// A process owns the live production database until its parent kills it after the operation.
    #[expect(
        clippy::disallowed_methods,
        reason = "the child process of a test receives its crash point through the environment"
    )]
    fn crash_flush_process(path: std::ffi::OsString) -> ! {
        let point = std::env::var("SHUKUZO_FLUSH_POINT").unwrap();
        let recovery = Recovery::new();
        let store = recovery
            .open_pruned(
                Path::new(&path),
                if point == "validated" { Some(NonZeroU32::new(1).unwrap()) } else { None },
            )
            .unwrap();
        if point != "creation" {
            recovery.bootstrap(&store).unwrap();
        }
        let mut requests = None;
        match point.as_str() {
            "creation" | "bootstrap" => {}
            "finality" | "following" => {
                recovery.operate_open(&store, 0).unwrap();
                if point == "following" {
                    AuxStore::insert_aux(
                        &*store,
                        &[(b"after-flush".as_slice(), b"unfinalized".as_slice())],
                        &[],
                    )
                    .unwrap();
                }
            }
            "justification" => {
                recovery.operate_open(&store, 0).unwrap();
                store
                    .append_justification(
                        recovery.headers[1].hash(),
                        (sp_consensus_grandpa::GRANDPA_ENGINE_ID, b"justification".to_vec()),
                    )
                    .unwrap();
            }
            "requests-create" | "requests-reserve" | "requests-prune" => {
                let counts = crate::execution::Requests::open(Arc::clone(&store), 1 << 20).unwrap();
                if point != "requests-create" {
                    assert!(counts.reserve(b"peer", 61, b"block", &[]).unwrap());
                }
                if point == "requests-prune" {
                    counts.prune_before(62).unwrap();
                }
                requests = Some(counts);
            }
            "runtime-preparation" | "runtime-call" => {
                let code = store.runtime(&runtime_facts_code()).unwrap();
                if point == "runtime-preparation" {
                    let _ = code.metadata().unwrap();
                } else {
                    let _ = code
                        .serialized_call(
                            crate::runtime::Call::parse("Metadata_metadata", &[]).unwrap(),
                        )
                        .unwrap();
                }
            }
            "validated" => {
                {
                    let _writing = store.core.writing.lock();
                    let write = store.core.db.begin_write().unwrap();
                    let _ = write
                        .open_table(crate::execution::EXECUTED)
                        .unwrap()
                        .insert(61, 61)
                        .unwrap();
                    store.commit_flushed(write, store.core.facts()).unwrap();
                }
                store.refresh_validated().unwrap();
                assert_eq!(store.validated().unwrap(), Some(61));
            }
            "closing" => recovery.import(&store, 0, 2, |_, _| {}),
            _ => panic!("unknown crash point {point}"),
        }
        let _requests = requests;
        println!("FLUSH_READY");
        io::stdout().flush().unwrap();
        loop {
            std::thread::park();
        }
    }

    /// Kills the live owner after exactly the selected operation, before any later closing can flush it.
    fn crash_image(point: &str) {
        let directory = shukuzo_test_utils::directory::scratch();
        let mut process = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "store::tests::recovery::tests::crash_image_opens_without_repair",
                "--nocapture",
            ])
            .env("SHUKUZO_FLUSH_CRASH", directory.path())
            .env("SHUKUZO_FLUSH_POINT", point)
            .stdout(std::process::Stdio::piped())
            .spawn()
            .unwrap();
        let mut output = io::BufReader::new(process.stdout.take().unwrap());
        let mut line = String::new();
        loop {
            assert!(output.read_line(&mut line).unwrap() > 0, "child ended at {point}: {line}");
            if line.contains("FLUSH_READY") {
                break;
            }
            line.clear();
        }
        process.kill().unwrap();
        assert!(!process.wait().unwrap().success());
        let repairs = Arc::new(AtomicUsize::new(0));
        let observed = Arc::clone(&repairs);
        let mut builder = redb::Database::builder();
        let _ = builder.set_cache_size(8 << 20).set_repair_callback(move |_| {
            let _ = observed.fetch_add(1, Ordering::Relaxed);
        });
        // Inspect before Store::open can repair or change the image.
        let database_path = if point.starts_with("requests-") {
            directory.path().join("executions/requests.redb")
        } else {
            directory.path().join("store.redb")
        };
        let database = builder.open(database_path).unwrap();
        let read = database.begin_read().unwrap();
        if point.starts_with("requests-") {
            type Key<'a> = (&'a [u8], &'a [u8], &'a [u8]);
            const COUNTS: redb::TableDefinition<'_, Key<'static>, (u32, u8)> =
                redb::TableDefinition::new("state_requests");
            let counts = read.open_table(COUNTS).unwrap();
            let values =
                counts.iter().unwrap().map(|row| row.unwrap().1.value()).collect::<Vec<_>>();
            assert_eq!(
                values,
                if point == "requests-reserve" { vec![(61, 1)] } else { Vec::new() },
                "{point}"
            );
        } else {
            let expected = match point {
                "creation" => None,
                "bootstrap" | "validated" | "runtime-preparation" | "runtime-call" => Some(61),
                "finality" | "following" | "justification" => Some(62),
                "closing" => Some(63),
                _ => unreachable!(),
            };
            let head = read
                .open_table(crate::store::RESUME)
                .unwrap()
                .get(0)
                .unwrap()
                .map(|head| head.value());
            assert_eq!(
                head.map(|(number, _)| number),
                expected,
                "completed finality regressed at {point}"
            );
            match point {
                "justification" => {
                    let blocks = read.open_table(crate::block::BLOCKS).unwrap();
                    let row = blocks
                        .get(crate::block::Key { number: 62, hash: head.unwrap().1 })
                        .unwrap()
                        .unwrap();
                    let appended = u64::from(
                        crate::store::metadata(
                            &read.open_table(crate::store::METADATA).unwrap(),
                            crate::store::APPENDED,
                        )
                        .unwrap(),
                    );
                    let crate::block::Row { proofs: proof, .. } = row.value();
                    assert_eq!(
                        crate::block::tests::justification(proof, appended).unwrap().as_deref(),
                        Some(b"justification".as_slice())
                    );
                }
                "validated" => assert_eq!(
                    read.open_table(crate::store::METADATA)
                        .unwrap()
                        .get(crate::store::VALIDATED)
                        .unwrap()
                        .map(|value| value.value()),
                    Some(61)
                ),
                "following" => assert!(
                    read.open_table(crate::store::blockchain::AUX)
                        .unwrap()
                        .get(b"after-flush".as_slice())
                        .unwrap()
                        .is_none()
                ),
                "closing" => {
                    assert!(read.open_table(crate::store::FILES).unwrap().iter().unwrap().any(
                        |row| {
                            let (key, value) = row.unwrap();
                            matches!(key.value().0, Kind::Chain(crate::file::Chain::Block))
                                && *value.value().range.blocks().end() == 63
                        }
                    ))
                }
                "runtime-preparation" | "runtime-call" => {
                    let facts = read.open_table(crate::runtime::PREPARED).unwrap();
                    assert!(
                        facts.get(runtime_facts_hash()).unwrap().is_none(),
                        "derived runtime facts commit without a flush"
                    );
                }
                _ => {}
            }
        }
        assert_eq!(repairs.load(Ordering::Relaxed), 0, "{point}: flushed image needed full repair");
        if point.starts_with("runtime-") {
            drop((read, database));
            runtime_facts_derive_again(directory.path(), point);
        }
    }

    fn runtime_facts_code() -> Vec<u8> {
        shukuzo_test_support::runtime::metadata_code(
            99,
            1,
            shukuzo_test_support::runtime::empty_metadata(),
        )
    }

    fn runtime_facts_hash() -> [u8; 32] {
        sp_core::blake2_256(&runtime_facts_code())
    }

    /// The store a kill left without its unflushed runtime facts derives them again from their code
    /// on their next use, and its close flushes them.
    fn runtime_facts_derive_again(path: &Path, point: &str) {
        let store = Recovery::new().open(path).unwrap();
        let code = store.runtime(&runtime_facts_code()).unwrap();
        if point == "runtime-preparation" {
            let _ = code.metadata().unwrap();
        } else {
            let _ = code
                .serialized_call(crate::runtime::Call::parse("Metadata_metadata", &[]).unwrap())
                .unwrap();
        }
        drop(code);
        drop(store);
        let database = redb::Database::open(path.join("store.redb")).unwrap();
        let read = database.begin_read().unwrap();
        let facts = read.open_table(crate::runtime::PREPARED).unwrap();
        let hash = runtime_facts_hash();
        let row = facts.get(hash).unwrap().unwrap();
        #[expect(clippy::type_complexity, reason = "the persisted exact runtime call facts")]
        let ((version, selected, calls), _aura): (
            (sp_version::RuntimeVersion, Option<Vec<u8>>, Vec<((String, Vec<u8>), Vec<u8>)>),
            Option<Vec<u8>>,
        ) = shukuzo_core::scale::decode_all(row.value()).unwrap();
        assert_eq!(version.spec_version, 99);
        assert!(calls.iter().any(|((method, input), bytes)| method == "Metadata_metadata"
            && input.is_empty()
            && !bytes.is_empty()));
        if point == "runtime-preparation" {
            let identity = sp_core::blake2_256(&selected.unwrap());
            let index = read.open_table(crate::runtime::METADATA_IDENTITIES).unwrap();
            assert!(index.get((identity, hash)).unwrap().is_some());
        }
    }

    #[test]
    #[expect(
        clippy::disallowed_methods,
        reason = "the test runs itself as a child process, and the environment is the only channel to it"
    )]
    fn crash_image_opens_without_repair() {
        if let Some(path) = std::env::var_os("SHUKUZO_FLUSH_CRASH") {
            crash_flush_process(path);
        }
        crash_image("creation");
    }

    #[test]
    fn bootstrap_crash_image_opens_without_repair() {
        crash_image("bootstrap");
    }

    #[test]
    fn finality_crash_image_opens_without_repair() {
        crash_image("finality");
    }

    #[test]
    fn following_crash_image_opens_without_repair() {
        crash_image("following");
    }

    #[test]
    fn closing_crash_image_opens_without_repair() {
        crash_image("closing");
    }

    #[test]
    fn justification_crash_image_opens_without_repair() {
        crash_image("justification");
    }

    #[test]
    fn validated_crash_image_opens_without_repair() {
        crash_image("validated");
    }

    #[test]
    fn runtime_preparation_crash_image_opens_without_repair() {
        crash_image("runtime-preparation");
    }

    #[test]
    fn runtime_call_crash_image_opens_without_repair() {
        crash_image("runtime-call");
    }

    #[test]
    fn requests_creation_crash_image_opens_without_repair() {
        crash_image("requests-create");
    }

    #[test]
    fn requests_reservation_crash_image_opens_without_repair() {
        crash_image("requests-reserve");
    }

    #[test]
    fn requests_pruning_crash_image_opens_without_repair() {
        crash_image("requests-prune");
    }

    /// SDK auxiliary updates without finality do not flush by a block count.
    #[test]
    fn following_writes_do_not_flush() {
        let recovery = Recovery::new();
        let directory = shukuzo_test_utils::directory::scratch();
        let store = recovery.open(directory.path()).unwrap();
        recovery.bootstrap(&store).unwrap();
        let before = store.core.writes.flushed.get();
        for number in 0..store.chain().blocks_per_file() {
            let value = number.to_le_bytes();
            AuxStore::insert_aux(&*store, &[(b"held".as_slice(), value.as_slice())], &[]).unwrap();
        }
        assert_eq!(store.core.writes.flushed.get(), before, "held updates added a flush");
    }

    /// The commit owner counts and times flushes, including the explicit final flush at drop.
    #[test]
    fn flushed_commit_counts_match_database_syncs() {
        let recovery = Recovery::new();
        let directory = shukuzo_test_utils::directory::scratch();
        let store = recovery.open(directory.path()).unwrap();
        recovery.bootstrap(&store).unwrap();
        let writes = store.core.writes.clone();
        let before = (
            writes.flushed.get(),
            writes.unflushed.get(),
            writes.database_syncs.get(),
            writes.flush.get_sample_count(),
        );
        AuxStore::insert_aux(&*store, &[(b"held".as_slice(), b"value".as_slice())], &[]).unwrap();
        assert_eq!(writes.flushed.get(), before.0);
        assert_eq!(writes.unflushed.get(), before.1 + 1);
        assert_eq!(writes.flush.get_sample_count(), before.3);
        recovery.operate_open(&store, 0).unwrap();
        assert_eq!(writes.flushed.get(), before.0 + 1);
        assert_eq!(writes.database_syncs.get(), before.2 + 2);
        assert_eq!(writes.flush.get_sample_count(), before.3 + 1);
        AuxStore::insert_aux(&*store, &[(b"last".as_slice(), b"value".as_slice())], &[]).unwrap();
        let closed = store.closed();
        drop(store);
        assert!(closed.wait(Duration::ZERO));
        let _ = closed.head().unwrap().unwrap();
        assert_eq!(writes.flushed.get(), before.0 + 2);
        assert_eq!(writes.flush.get_sample_count(), before.3 + 2);
    }

    /// The final owner explicitly flushes held commits before redb's own close cleanup.
    #[test]
    fn shutdown_flushes_held_commits_explicitly() {
        let recovery = Recovery::new();
        let directory = shukuzo_test_utils::directory::scratch();
        let store = recovery.open(directory.path()).unwrap();
        recovery.bootstrap(&store).unwrap();
        AuxStore::insert_aux(&*store, &[(b"held".as_slice(), b"value".as_slice())], &[]).unwrap();
        let writes = store.core.writes.clone();
        let before = writes.flushed.get();
        let closed = store.closed();
        drop(store);
        assert!(closed.wait(Duration::ZERO));
        let _ = closed.head().unwrap().unwrap();
        assert_eq!(writes.flushed.get(), before + 1, "shutdown omitted the explicit flush");
    }

    /// A completed flush leaves no shutdown commit for the store to perform.
    #[test]
    fn shutdown_after_a_flush_writes_nothing() {
        let recovery = Recovery::new();
        let directory = shukuzo_test_utils::directory::scratch();
        let store = recovery.open(directory.path()).unwrap();
        recovery.bootstrap(&store).unwrap();
        recovery.operate_open(&store, 0).unwrap();
        let writes = store.core.writes.clone();
        let before = writes.flushed.get();
        let closed = store.closed();
        drop(store);
        assert!(closed.wait(Duration::ZERO));
        let _ = closed.head().unwrap().unwrap();
        // redb 4.2.0 src/db.rs:1352 flushes allocator state and the shutdown header when closing.
        assert_eq!(writes.flushed.get(), before);
    }

    /// The history of a segment crash cut at `point`, opened at `path`: a small close of the
    /// generation after the bootstrap's range, or the range merge of the bootstrap's range, whose
    /// generation was drained first. With `park`, the process stops forever at the cut's
    /// synchronization: a small close's first kept file sync or its one directory sync, or the range
    /// merge's directory sync.
    fn segment_history(path: &Path, point: &str, park: bool) -> (Recovery, Arc<Store>) {
        let merge = point == "range-merge";
        let recovery = Recovery::new();
        let store = recovery.open(path).unwrap();
        recovery.bootstrap(&store).unwrap();
        if merge {
            recovery.import(&store, 0, 1, |_, _| {});
            recovery.commit(&store, 1).unwrap();
            crate::store::tests::drain(&store);
        } else {
            recovery.import(&store, 0, recovery.changes.len(), |_, _| {});
        }
        let _parking = park.then(|| {
            let directory = store.core.directory.clone();
            let point = point.to_owned();
            let observer: crate::sync::testing::Observer = Arc::new(move |_, synced, _| {
                let cut = if point == "small-close-synced" {
                    synced.parent() == Some(directory.join("pending").as_path())
                } else {
                    synced == directory
                };
                if cut {
                    println!("SEGMENT_READY");
                    io::stdout().flush().unwrap();
                    loop {
                        std::thread::park();
                    }
                }
            });
            crate::sync::testing::observe(&store.core.directory, observer)
        });
        if merge {
            Recovery::settle(&store).unwrap();
        } else {
            crate::store::tests::drain(&store);
        }
        (recovery, store)
    }

    /// One block's main pairs and child value.
    type BlockReads = (Vec<(Vec<u8>, Vec<u8>)>, Option<Vec<u8>>);

    /// Every block's main pairs and child value as `store` reads them, after it imports the blocks a
    /// range merge cut left.
    fn segment_reads(recovery: &Recovery, store: &Store) -> Vec<BlockReads> {
        let head = store.head().unwrap().0 - recovery.headers[0].number;
        recovery.import(store, head as usize, recovery.changes.len(), |_, _| {});
        recovery
            .headers
            .iter()
            .map(|header| {
                let state = sc_client_api::backend::Backend::state_at(
                    store,
                    header.hash(),
                    sc_client_api::backend::TrieCacheContext::Untrusted,
                )
                .unwrap();
                (
                    state.pairs(Default::default()).unwrap().map(Result::unwrap).collect(),
                    state.child_storage(&recovery.child, b"key").unwrap(),
                )
            })
            .collect()
    }

    /// A process killed at a small close's first kept file sync, at its one directory sync after
    /// both segments have their names, or at a range merge's directory sync reopens without repair
    /// and reads every block as a store that completed the operation, then drains and closes again.
    #[test]
    #[expect(
        clippy::disallowed_methods,
        reason = "the test runs itself as a child process, and the environment is the only channel to it"
    )]
    fn segment_crash_cuts_recover_every_read() {
        if let (Some(path), Ok(point)) =
            (std::env::var_os("SHUKUZO_SEGMENT_CRASH"), std::env::var("SHUKUZO_SEGMENT_POINT"))
        {
            let _ = segment_history(Path::new(&path), &point, true);
            panic!("{point} completed without reaching its cut");
        }
        for point in ["small-close-synced", "small-close-named", "range-merge"] {
            let reference = shukuzo_test_utils::directory::scratch();
            let (recovery, completed) = segment_history(reference.path(), point, false);
            let expected = segment_reads(&recovery, &completed);
            drop(completed);
            let directory = shukuzo_test_utils::directory::scratch();
            let mut process = std::process::Command::new(std::env::current_exe().unwrap())
                .args([
                    "--exact",
                    "store::tests::recovery::tests::segment_crash_cuts_recover_every_read",
                    "--nocapture",
                ])
                .env("SHUKUZO_SEGMENT_CRASH", directory.path())
                .env("SHUKUZO_SEGMENT_POINT", point)
                .stdout(std::process::Stdio::piped())
                .spawn()
                .unwrap();
            let mut output = io::BufReader::new(process.stdout.take().unwrap());
            let mut line = String::new();
            loop {
                assert!(
                    output.read_line(&mut line).unwrap() > 0,
                    "child ended before {point}: {line}"
                );
                if line.contains("SEGMENT_READY") {
                    break;
                }
                line.clear();
            }
            process.kill().unwrap();
            assert!(!process.wait().unwrap().success());
            let store = recovery.open(directory.path()).unwrap();
            Recovery::settle(&store).unwrap();
            assert_eq!(segment_reads(&recovery, &store), expected, "{point}");
            crate::store::tests::freeze(&store);
            {
                let closing = store.closing.lock();
                while store.drain(&closing, None).unwrap() {}
            }
            Recovery::settle(&store).unwrap();
            assert_eq!(segment_reads(&recovery, &store), expected, "{point} drained");
        }
    }
}
