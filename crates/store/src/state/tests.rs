use super::*;
use parity_scale_codec::Encode as _;

use core::time::Duration;
use std::collections::BTreeMap;
use std::os::unix::fs::FileExt as _;
use std::sync::mpsc;

use redb::{AccessGuard, ReadableTable as _, ReadableTableMetadata as _};
use sc_client_api::backend::{Backend as _, BlockImportOperation as _, NewBlockState};
use shukuzo_core::block::Header;
use shukuzo_test_support::{rows, spec};
use sp_core::Pair as _;
use sp_io::MultiRemovalResults;
use sp_runtime::traits::Hash as _;
use sp_runtime_interface::Externalities as _;
use sp_state_machine::{Backend, Ext, IterArgs, OverlayedChanges};
use sp_trie::{LayoutV1, MemoryDB, TrieDBBuilder};
use trie_db::TrieDBNodeIterator;

use crate::state::backend::tests::{child_keys, choice, compare, top, value};
use crate::store::tests::open;
use crate::{Store, Unfinalized};

/// What a writer or reader of the index calls at each point.
pub(crate) type Pause = Arc<dyn Fn(OverlayEvent) + Send + Sync>;

static POINTS: parking_lot::Mutex<Vec<(usize, Pause)>> = parking_lot::Mutex::new(Vec::new());

impl NonCanonicalOverlay {
    pub(crate) fn set_points(&self, hook: Option<Pause>) {
        let address = core::ptr::from_ref(self).addr();
        let mut points = POINTS.lock();
        points.retain(|(held, _)| *held != address);
        if let Some(hook) = hook {
            points.push((address, hook));
        }
    }
}

pub(crate) fn reached(rows: &NonCanonicalOverlay, point: OverlayEvent) {
    let address = core::ptr::from_ref(rows).addr();
    let hook =
        POINTS.lock().iter().find(|(held, _)| *held == address).map(|(_, hook)| Arc::clone(hook));
    if let Some(hook) = hook {
        hook(point);
    }
}

thread_local! {
    #[expect(
        clippy::disallowed_types,
        reason = "each test thread counts its own merkle views and reads the count on that thread"
    )]
    pub(crate) static MERKLE_VIEWS: core::cell::Cell<usize> = const { core::cell::Cell::new(0) };
}

/// A held block's journal for one full read: its memory, or its scratch file's bytes read once.
#[clippy::has_significant_drop]
pub(crate) enum Loaded {
    BlockJournal(Arc<BlockJournal>),
    Read(crate::changes::Journal),
}

impl Drop for Loaded {
    fn drop(&mut self) {
        if let Self::Read(journal) = self {
            crate::tests::journals::dropped(journal.bytes());
        }
    }
}

impl core::ops::Deref for Loaded {
    type Target = crate::changes::Journal;

    fn deref(&self) -> &crate::changes::Journal {
        match self {
            Self::BlockJournal(kept) => match &**kept {
                BlockJournal::Memory(journal) => journal,
                // reason: `BlockOverlay::journal` reads a spilled journal into `Read`.
                BlockJournal::File(_) => unreachable!("a loaded spilled journal is read"),
            },
            Self::Read(journal) => journal,
        }
    }
}

impl JournalFile {
    /// The whole journal, read once and checked as a full read checks it: the file's length,
    /// each node record against its recorded hash and the reference section against its digest.
    fn journal(&self) -> Result<crate::changes::Journal, StoreError> {
        let file = std::fs::File::open(&self.path).map_err(StoreError::Open)?;
        if file.metadata().map_err(StoreError::Inspect)?.len() != self.length {
            return Err(StoreError::MalformedJournal);
        }
        let Ok(length) = usize::try_from(self.length) else {
            return Err(StoreError::MalformedJournal);
        };
        let mut bytes = vec![0; length];
        file.read_exact_at(&mut bytes, 0).map_err(StoreError::Read)?;
        let journal =
            crate::changes::Journal::walked(bytes.into_boxed_slice(), self.nodes, self.references)?;
        for (index, node) in (0_u32..).zip(journal.nodes()) {
            let at = usize::try_from(node.offset()).unwrap();
            let header = &journal.bytes()[at..at + crate::changes::NODE_HEADER];
            self.recorded.check(index, header, node.key(), node.node())?;
        }
        let references = &journal.bytes()[journal.reference_offset()..];
        if sp_core::hashing::blake2_256(references) != self.digest {
            return Err(StoreError::MalformedJournal);
        }
        Ok(journal)
    }
}

impl NonCanonicalOverlay {
    /// An index that never spills, for tests that build held blocks without a store.
    pub(crate) fn unbounded() -> Self {
        Self::new(
            std::path::PathBuf::new(),
            Arc::new(SharedCache::new(u64::MAX, crate::SeedableRandomState::fixed())),
        )
    }

    pub(crate) fn len(&self) -> usize {
        self.rows.read().len()
    }

    pub(crate) fn nodes(&self) -> usize {
        self.nodes.read().table.len()
    }

    /// Keeps at most `capacity` bytes of journals in memory from the next import on.
    pub(crate) fn limit(&self, capacity: u64) {
        // reason: the limit is read by the next spill; no other memory depends on it.
        self.capacity.store(capacity, core::sync::atomic::Ordering::Relaxed);
    }
}

impl BlockOverlay {
    /// The block's journal for one full read, its scratch file read and checked once.
    pub(crate) fn journal(&self) -> Result<Loaded, StoreError> {
        let kept = self.0.journal.load_full();
        Ok(match &*kept {
            BlockJournal::Memory(_) => Loaded::BlockJournal(kept),
            BlockJournal::File(spilled) => {
                let journal = spilled.journal()?;
                crate::tests::journals::loaded(journal.bytes());
                Loaded::Read(journal)
            }
        })
    }

    /// Whether the block's journal lies in scratch.
    pub(crate) fn spilled(&self) -> bool {
        matches!(&**self.0.journal.load(), BlockJournal::File(_))
    }

    /// The block's journal storage as it is now, which a test watches drop.
    #[expect(
        clippy::disallowed_types,
        reason = "the test watches the journal's storage drop without keeping it alive"
    )]
    pub(crate) fn kept(&self) -> std::sync::Weak<BlockJournal> {
        Arc::downgrade(&self.0.journal.load_full())
    }

    /// Where the block keeps its journal, which a test watches drop.
    #[expect(
        clippy::disallowed_types,
        reason = "the test watches the journal's slot drop without keeping it alive"
    )]
    pub(crate) fn stored(&self) -> std::sync::Weak<arc_swap::ArcSwap<BlockJournal>> {
        Arc::downgrade(&self.0.journal)
    }

    /// The scratch file of a spilled journal, which a test corrupts.
    pub(crate) fn scratch(&self) -> Option<std::fs::File> {
        match &**self.0.journal.load() {
            BlockJournal::Memory(_) => None,
            BlockJournal::File(spilled) => Some(
                std::fs::OpenOptions::new().read(true).write(true).open(&spilled.path).unwrap(),
            ),
        }
    }

    /// Whether both are one block's one handle.
    pub(crate) fn same(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.0, &other.0)
    }

    pub(crate) fn rows(&self) -> &Arc<NonCanonicalOverlay> {
        &self.0.rows
    }
}

impl BlockTrie<FlatStorage> {
    /// This state with a node cache that holds nothing, so every node read reaches the store.
    pub(crate) fn uncached(mut self) -> Self {
        self.trie.backend_storage_mut().cache =
            Arc::new(SharedCache::new(0, crate::SeedableRandomState::fixed()));
        self
    }
}

impl FlatStorage {
    pub(crate) fn holds_unfinalized(&self) -> bool {
        self.unfinalized.is_some()
    }
}

/// A stored row's merkle entry with its key, threshold flag and value.
struct Flattened {
    entry: Key<Box<[u8]>>,
    row: RawRow,
}

/// A stored row as its merkle entry with its key, threshold flag and value, or `None` for a
/// deletion.
fn flat_row(
    row: Result<
        (AccessGuard<'_, &'static [u8]>, AccessGuard<'_, flat::Row<'static>>),
        redb::StorageError,
    >,
) -> Option<Result<Flattened, redb::StorageError>> {
    let (key, value) = match row {
        Ok(row) => row,
        Err(error) => return Some(Err(error)),
    };
    let StorageBytes { hashed, bytes: value } = value.value().value?;
    Some(Ok(Flattened {
        entry: Entry::of(key.value()).into_owned(),
        row: RawRow {
            key: Vec::from(key.value()),
            value: StorageBytes { hashed, bytes: Vec::from(value) },
        },
    }))
}

/// Rebuilds the merkle values of a table.
pub(crate) fn merkle(
    table: &redb::Table<'_, &'static [u8], flat::Row<'static>>,
) -> Result<(MerkleValues, MemoryDB<BlakeTwo256>), StoreError> {
    let mut rows = table.iter()?.filter_map(flat_row).peekable();
    let mut db = MemoryDB::<BlakeTwo256>::default();
    let mut elements = Vec::new();
    while let Some(row) = rows.next() {
        let Flattened { entry, row: RawRow { key, value: StorageBytes { hashed, bytes: value } } } =
            row?;
        let (hashed, value) = match &entry {
            Key::Short(_) => (
                hashed,
                if hashed { Vec::from(db.insert(EMPTY_PREFIX, &value).as_bytes()) } else { value },
            ),
            Key::Prefix(_) | Key::ChildRoots => {
                let mut group = vec![RawRow { key, value: StorageBytes { hashed, bytes: value } }];
                while let Some(following) = rows.next_if(|candidate| match candidate {
                    Ok(next) => next.entry == entry,
                    Err(_) => true,
                }) {
                    group.push(following?.row);
                }
                let root = merkle::rebuild(&mut db, &group)?;
                // reason: rebuild stores every group's root, whose full keys share its entry.
                let node =
                    db.get(&root, EMPTY_PREFIX).expect("a rebuild stores every group's root");
                (false, node)
            }
        };
        elements.push((entry, Some(StorageBytes { hashed, bytes: value })));
    }
    // reason: ordered Entry::of groups are unique; apply moves their standalone depth-zero
    // nodes to the depths their neighbours determine without sorting the groups again.
    let merkle = MerkleValues::new(Vec::new())?.apply(elements, |_, _| 0)?;
    let _ = merkle.materialize(&mut db);
    Ok((merkle, db))
}

#[test]
fn bootstrap_merkle_matches_full_rebuild() {
    let mut input = vec![
        (Vec::new(), vec![1; 64]),
        (vec![0x10], vec![2; 96]),
        ([vec![0x10; 32], vec![0]].concat(), vec![3; 64]),
        ([vec![0x10; 32], vec![1]].concat(), vec![4; 65]),
        (vec![0x11], vec![5; 8]),
        ([vec![0x11; 32], vec![0]].concat(), vec![6; 64]),
        ([vec![0x11; 32], vec![1]].concat(), vec![7; 80]),
        (b":code".to_vec(), vec![8; 64]),
        (vec![0x20; 31], vec![9; 96]),
        ([vec![0x20; 32], vec![0]].concat(), vec![10; 64]),
        (vec![0x80; 32], vec![11; 64]),
        ([vec![0x80; 32], vec![0]].concat(), vec![12; 64]),
        (vec![0xFF; 31], vec![13; 64]),
    ];
    for child in [b"a".as_slice(), b"longer".as_slice()] {
        input.push((ChildInfo::new_default(child).prefixed_storage_key().to_vec(), vec![14; 32]));
    }
    input.sort_unstable_by(|left, right| left.0.cmp(&right.0));
    for layout in 0..3 {
        let directory = tempfile::tempdir().unwrap();
        let db = redb::Database::create(directory.path().join("state.redb")).unwrap();
        let write = db.begin_write().unwrap();
        let mut table = write.open_table(STATE).unwrap();
        let rows: Vec<_> = input
            .iter()
            .enumerate()
            .map(|(index, (key, value))| {
                let hashed = value.len() >= 33
                    && match layout {
                        0 => false,
                        1 => true,
                        _ => index % 2 == 0,
                    };
                let _ = table
                    .insert(
                        key.as_slice(),
                        flat::Row::at(Some(StorageBytes { hashed, bytes: value.as_slice() }), 0),
                    )
                    .unwrap();
                RawRow { key: key.clone(), value: StorageBytes { hashed, bytes: value.clone() } }
            })
            .collect();
        let mut reference = MemoryDB::<BlakeTwo256>::default();
        let root = merkle::rebuild(&mut reference, &rows).unwrap();
        if layout < 2 {
            assert_eq!(
                root,
                BlakeTwo256::trie_root(
                    input.clone(),
                    if layout == 0 { StateVersion::V0 } else { StateVersion::V1 }
                )
            );
        }
        let trie = TrieDBBuilder::<LayoutV1<BlakeTwo256>>::new(&reference, &root).build();
        let mut elements: Vec<merkle::Row> = Vec::new();
        for RawRow { key, value: StorageBytes { hashed, bytes: value } } in &rows {
            let entry = Entry::of(key).into_owned();
            if elements.last().is_some_and(|previous| previous.entry == entry) {
                continue;
            }
            let (hashed, value) = match &entry {
                Key::Short(_) => (
                    *hashed,
                    if *hashed {
                        BlakeTwo256::hash(value).as_bytes().to_vec()
                    } else {
                        value.clone()
                    },
                ),
                Key::Prefix(_) | Key::ChildRoots => {
                    let mut nodes = TrieDBNodeIterator::new(&trie).unwrap();
                    nodes.prefix(entry.bytes()).unwrap();
                    (false, nodes.next().unwrap().unwrap().2.data().to_vec())
                }
            };
            elements.push(merkle::Row { entry, value: StorageBytes { hashed, bytes: value } });
        }
        let expected = MerkleValues::new(elements).unwrap();
        let result = merkle(&table);
        assert!(result.is_ok());
        let (actual, nodes) = result.unwrap();
        assert_eq!(actual.root(), root, "layout {layout}");
        assert_eq!(actual.encode(1), expected.encode(1), "layout {layout}");
        assert_eq!(nodes.get(&root, EMPTY_PREFIX), reference.get(&root, EMPTY_PREFIX));
        for RawRow { key, value: StorageBytes { hashed: _, bytes: value } } in &rows {
            let read = sp_trie::read_trie_value::<LayoutV1<BlakeTwo256>, _>(
                &nodes, &root, key, None, None,
            );
            assert!(read.is_ok());
            assert_eq!(read.unwrap(), Some(value.clone()));
        }
        assert_eq!(table.len().unwrap(), rows.len() as u64);
    }
    let directory = tempfile::tempdir().unwrap();
    let db = redb::Database::create(directory.path().join("state.redb")).unwrap();
    let write = db.begin_write().unwrap();
    let table = write.open_table(STATE).unwrap();
    let (values, nodes) = merkle(&table).unwrap();
    assert_eq!(values.elements(), []);
    assert_eq!(values.root(), merkle::EMPTY_TRIE_ROOT);
    assert_eq!(nodes.get(&values.root(), EMPTY_PREFIX), Some(vec![0]));
}

/// Opening a State at a held block hashes no header: each held block keeps the hash it was
/// materialized with, so the opening allocates nothing for a header, here one whose digest
/// holds a 1 MiB item.
#[test]
fn opening_a_held_state_hashes_no_header() {
    let directory = tempfile::tempdir().unwrap();
    let chain = crate::store::tests::Signed::bootstrapped(Vec::new());
    let store = chain.open(directory.path(), None);
    let state = store.state().unwrap();
    let parent = &chain.headers[0];
    let header = Header {
        number: parent.number + 1,
        parent_hash: parent.hash(),
        state_root: *state.root(),
        extrinsics_root: parent.extrinsics_root,
        digest: sp_runtime::generic::Digest {
            logs: vec![sp_runtime::DigestItem::Other(vec![7; 1 << 20])],
        },
    };
    let held = Materialized::new(
        &state,
        Unfinalized::new(
            header.clone(),
            Vec::new(),
            Vec::new(),
            StateVersion::V1,
            crate::Parents::seeded(crate::SeedableRandomState::fixed()),
        ),
    )
    .unwrap();
    let (opened, peak) = crate::tests::allocated(|| state.above(&[&held]));
    assert_eq!(*opened.unwrap().root(), header.state_root);
    assert!(peak < 1 << 20, "the opening allocated {peak} bytes, a header's encoding");
}

#[test]
fn held_overlay_cursors_match_sdk_across_finality() {
    const RUNS: usize = 512;
    let directory = tempfile::tempdir().unwrap();
    let prefix = [0x42; 32];
    let key = |index: u32| [&prefix[..], &index.to_be_bytes()].concat();
    let child = ChildInfo::new_default(b"middle");
    let other = ChildInfo::new_default(b"a");
    let initial = [0, 128, 1024, 1025]
        .into_iter()
        .map(|index| (key(index), Some(vec![3; 8])))
        .collect::<Vec<_>>();
    let mut sdk = sp_state_machine::new_in_mem::<BlakeTwo256>();
    sdk.insert(
        vec![
            (
                None,
                initial
                    .iter()
                    .cloned()
                    .chain([(
                        sp_storage::well_known_keys::CODE.to_vec(),
                        Some(crate::store::tests::runtime_code()),
                    )])
                    .collect(),
            ),
            (Some(child.clone()), initial.clone()),
            (Some(other.clone()), initial.clone()),
        ],
        StateVersion::V1,
    );
    let first = Header {
        number: 1,
        parent_hash: H256::zero(),
        state_root: *sdk.root(),
        extrinsics_root: BlakeTwo256::ordered_trie_root(Vec::new(), StateVersion::V1),
        digest: Default::default(),
    };
    let store = Store::open(
        directory.path(),
        crate::chain::tests::chain(&[spec::fork(0, (first.hash(), first.number))]),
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
        None,
        &crate::testing::RANDOMNESS,
    )
    .unwrap();
    let finalized = store
        .chain()
        .authority_set()
        .advance(core::slice::from_ref(&first), None)
        .unwrap()
        .unwrap();
    let _ = {
        let _import_guard = store.import_lock().write();
        store.bootstrap(
            rows!(crate, &sdk, &[child.clone(), other.clone()], StateVersion::V1).into_iter(),
            &finalized,
            None,
        )
    }
    .unwrap();
    let mut state = store.state().unwrap();
    let mut expected = initial
        .into_iter()
        .map(|(key, value)| (key, (false, value.unwrap())))
        .collect::<BTreeMap<_, _>>();
    let mut previous = first;
    let mut finalizing = sdk.clone();
    let mut finalizing_previous = previous.clone();
    let mut headers = vec![previous.clone()];
    for index in 0..RUNS {
        let version = if index % 2 == 0 { StateVersion::V1 } else { StateVersion::V0 };
        let mut delta = vec![
            (key(index as u32 + 1), Some(vec![(index % 251) as u8; 40])),
            (key(RUNS as u32 + 2), Some(vec![(index % 251) as u8; 40])),
            (key(RUNS as u32 + 3), if index + 1 == RUNS { None } else { Some(vec![9; 40]) }),
        ];
        if index + 1 == RUNS {
            delta.push((key(1024), None));
        }
        let foreign = vec![(key(index as u32 + 1), Some(vec![255; 40]))];
        sdk.insert(
            vec![
                (None, delta.clone()),
                (Some(child.clone()), delta.clone()),
                (Some(other.clone()), foreign.clone()),
            ],
            version,
        );
        finalizing.insert(
            vec![
                (None, delta.clone()),
                (Some(child.clone()), delta.clone()),
                (Some(other.clone()), foreign.clone()),
            ],
            StateVersion::V1,
        );
        for (key, value) in &delta {
            match value {
                Some(value) => {
                    let _ =
                        expected.insert(key.clone(), (hashed(version, value.len()), value.clone()));
                }
                None => {
                    let _ = expected.remove(key);
                }
            }
        }
        let header = Header {
            number: previous.number + 1,
            parent_hash: previous.hash(),
            state_root: *sdk.root(),
            ..previous.clone()
        };
        let child_delta = delta.clone();
        let held = Materialized::new(
            &state,
            Unfinalized::new(
                header.clone(),
                delta.clone(),
                vec![
                    (child.storage_key().to_vec(), child_delta.clone()),
                    (other.storage_key().to_vec(), foreign.clone()),
                ],
                version,
                crate::Parents::seeded(crate::SeedableRandomState::fixed()),
            ),
        )
        // reason: the keeper supplies the SDK-computed root for these exact changes.
        .expect("native584 materialized transition");
        state = state.above(&[&held]).unwrap();
        let import_header = Header {
            number: finalizing_previous.number + 1,
            parent_hash: finalizing_previous.hash(),
            state_root: *finalizing.root(),
            ..finalizing_previous.clone()
        };
        let mut operation = store.begin_operation().unwrap();
        store.begin_state_operation(&mut operation, import_header.parent_hash).unwrap();
        crate::store::tests::update_storage(
            &mut operation,
            delta,
            vec![
                (child.storage_key().to_vec(), child_delta),
                (other.storage_key().to_vec(), foreign),
            ],
            StateVersion::V1,
        )
        .unwrap();
        operation
            .set_block_data(
                import_header.clone(),
                Some(Vec::new()),
                None,
                None,
                NewBlockState::Best,
            )
            .unwrap();
        store.commit_operation(operation).unwrap();
        previous = header;
        finalizing_previous = import_header;
        headers.push(finalizing_previous.clone());
    }
    assert_eq!(state.merkle().unwrap().root(), *sdk.root(), "native584 SDK root oracle");
    let lower = key(100);
    let upper = key(200);
    let absent = ChildInfo::new_default(b"absent");
    for namespace in [None, Some(&child)] {
        let mut args = IterArgs::default();
        args.child_info = namespace.cloned();
        let reference = sdk
            .pairs(args)
            .unwrap()
            .map(Result::unwrap)
            .filter(|(key, _)| key.starts_with(&prefix))
            .collect::<BTreeMap<_, _>>();
        assert_eq!(
            reference,
            expected.iter().map(|(key, (_, value))| (key.clone(), value.clone())).collect(),
            "native584 SDK value oracle"
        );
        for bounds in [
            (Bound::Included(prefix.as_slice()), Bound::Unbounded),
            (Bound::Excluded(lower.as_slice()), Bound::Included(upper.as_slice())),
            (Bound::Included(lower.as_slice()), Bound::Excluded(upper.as_slice())),
            (Bound::Excluded(upper.as_slice()), Bound::Included(lower.as_slice())),
        ] {
            let actual = state
                .flat()
                .owned_rows(namespace, &bounds)
                .unwrap()
                .map(|row| {
                    let (key, value) = row.unwrap();
                    (key, value)
                })
                .collect::<Vec<_>>();
            let wanted = expected
                .iter()
                .filter(|(key, _)| {
                    let key = key.as_slice();
                    let from = match bounds.0 {
                        Bound::Included(from) => key >= from,
                        Bound::Excluded(from) => key > from,
                        Bound::Unbounded => true,
                    };
                    let to = match bounds.1 {
                        Bound::Included(to) => key <= to,
                        Bound::Excluded(to) => key < to,
                        Bound::Unbounded => true,
                    };
                    from && to
                })
                .map(|(key, (hashed, value))| {
                    (key.clone(), StorageBytes { hashed: *hashed, bytes: value.clone() })
                })
                .collect::<Vec<_>>();
            assert_eq!(
                actual, wanted,
                "held range preserves newest writes, tombstones, forms and flat keys"
            );
        }
    }
    assert!(
        state
            .flat()
            .owned_rows(Some(&absent), &(Bound::Unbounded, Bound::Unbounded))
            .unwrap()
            .next()
            .is_none()
    );
    for namespace in [None, Some(&child)] {
        let mut args = IterArgs::default();
        args.child_info = namespace.cloned();
        args.prefix = Some(&prefix);
        let actual = state.pairs(args).unwrap().map(Result::unwrap).collect::<Vec<_>>();
        let wanted = expected
            .iter()
            .filter(|(key, _)| key.starts_with(&prefix))
            .map(|(key, (_, value))| (key.clone(), value.clone()))
            .collect::<Vec<_>>();
        assert_eq!(actual, wanted);
        for selected in [key(1), key(1024), key(RUNS as u32 + 3), key(RUNS as u32 + 4)] {
            let actual = match namespace {
                Some(child) => state.child_storage(child, &selected),
                None => state.storage(&selected),
            };
            assert_eq!(actual.unwrap(), expected.get(&selected).map(|(_, value)| value.clone()));
        }
    }
    for namespace in [None, Some(&child)] {
        for (selected, wanted) in [
            (
                key(RUNS as u32 + 2),
                (0..RUNS)
                    .map(|index| (index as u32 + 2, Some(vec![(index % 251) as u8; 40])))
                    .collect::<Vec<_>>(),
            ),
            (
                key(RUNS as u32 + 3),
                (0..RUNS)
                    .map(|index| {
                        (index as u32 + 2, if index + 1 == RUNS { None } else { Some(vec![9; 40]) })
                    })
                    .collect(),
            ),
            (key(1024), vec![(RUNS as u32 + 1, None)]),
        ] {
            let actual = state
                .storage_changes(namespace, &selected, 2..=RUNS as u32 + 1, || false)
                .unwrap()
                .continue_value()
                .unwrap()
                .unwrap()
                .map(Result::unwrap)
                .collect::<Vec<_>>();
            assert_eq!(
                actual, wanted,
                "change candidates preserve equal writes, forms and tombstones on the held lineage"
            );
        }
    }
    let polls = core::cell::Cell::new(0);
    let stopped = state
        .storage_changes(None, &key(RUNS as u32 + 2), 2..=RUNS as u32 + 1, || {
            polls.set(polls.get() + 1);
            polls.get() == 7
        })
        .unwrap()
        .continue_value()
        .unwrap()
        .unwrap()
        .collect::<Result<Vec<_>, _>>()
        .unwrap();
    assert!(stopped.len() < RUNS, "change cancellation stops within the next held version");
    assert_eq!(polls.get(), 7);
    let selected = key(RUNS as u32 + 3);
    let mut partial = state
        .storage_changes(None, &selected, 2..=RUNS as u32 + 1, || false)
        .unwrap()
        .continue_value()
        .unwrap()
        .unwrap();
    let row = partial.next().unwrap().unwrap();
    drop(partial);
    assert_eq!(row.0, 2, "a yielded version outlives its stream");
    let mut previous = Some(vec![9; 40]);
    let mut versions = 0;
    let mut changed = Vec::new();
    for row in state
        .storage_changes(None, &selected, 2..=RUNS as u32 + 1, || false)
        .unwrap()
        .continue_value()
        .unwrap()
        .unwrap()
    {
        let (number, value) = row.unwrap();
        assert_eq!(number, versions + 2);
        if value != previous {
            changed.push((number, value.clone()));
            previous = value;
        }
        versions += 1;
    }
    assert_eq!(versions, RUNS as u32);
    assert_eq!(changed, [(RUNS as u32 + 1, None)]);
    assert!(
        state
            .storage_changes(None, &key(1), 2..=RUNS as u32 + 1, || true)
            .unwrap()
            .continue_value()
            .unwrap()
            .is_none()
    );
    let last = headers.last().unwrap();
    let authority = sc_consensus_grandpa::AuthorityPair::from_seed(&[1; 32]);
    let proof = shukuzo_test_support::justification::justification(
        last,
        core::slice::from_ref(&authority),
        1,
        0,
    )
    .encode();
    let route = headers[1..].iter().collect::<Vec<_>>();
    crate::store::tests::finalize(&store, &route, proof, Vec::new()).unwrap();
    assert_eq!(store.head().unwrap().0, last.number);
    assert_eq!(store.state().unwrap().merkle().unwrap().root(), *finalizing.root());
}

/// Rows order by key, block number and their changes' allocation, consistently with
/// equality and through borrowed bounds: sibling forks at one number keep a row each, and a
/// bound at that number finds both.
#[test]
fn rows_order_sibling_forks_by_their_changes() {
    let blocks = [journal_changes(7, 1), journal_changes(7, 2), journal_changes(8, 1)];
    let versions = || {
        blocks.iter().flat_map(|changes| {
            crate::generation::storage_indices(changes)
                .map(move |index| IndexedVersion::new(changes, index))
        })
    };
    for (at, left) in versions().enumerate() {
        for (other, right) in versions().enumerate() {
            assert_eq!(left.cmp(&right), right.cmp(&left).reverse());
            assert_eq!(left == right, at == other);
            assert_eq!(left == right, left.cmp(&right).is_eq());
        }
    }
    let rows = versions().collect::<BTreeSet<_>>();
    assert_eq!(rows.len(), 3);
    let key = crate::generation::KeyRef::Storage { child: None, key: &[0x42; 36] };
    let start = Position { key, at: (7, 0) };
    let end = Position { key, at: (7, usize::MAX) };
    let found = rows_of(&rows, Bound::Included(&start), Bound::Included(&end))
        .map(|row| row.position().1.0)
        .collect::<Vec<_>>();
    assert_eq!(found, [7, 7]);
}

/// The index as it was before rows carried their key's extent: each row its changes and item,
/// ordered through the decoded key. The differential test below holds the index to it.
struct Reference(Arc<Changes>, u32);

impl Reference {
    fn position(&self) -> (crate::generation::KeyRef<'_>, (u32, usize)) {
        (crate::generation::key(&self.0, self.1), (self.0.number(), Arc::as_ptr(&self.0) as usize))
    }
}

impl PartialEq for Reference {
    fn eq(&self, other: &Self) -> bool {
        self.position() == other.position()
    }
}
impl Eq for Reference {}
impl PartialOrd for Reference {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}
impl Ord for Reference {
    fn cmp(&self, other: &Self) -> Ordering {
        self.position().cmp(&other.position())
    }
}

type Found = (u32, usize, u32);

fn found((changes, index): (Arc<Changes>, u32)) -> Found {
    (changes.number(), Arc::as_ptr(&changes) as usize, index)
}

fn reference_found(row: &Reference) -> Found {
    found((Arc::clone(&row.0), row.1))
}

/// The previous index's newest version of `key` at or below `at` among `held`'s blocks.
fn reference_version(
    rows: &BTreeSet<Reference>,
    held: &[BlockOverlay],
    child: Option<&[u8]>,
    key: &[u8],
    at: u32,
) -> Option<Found> {
    let key = crate::generation::KeyRef::Storage { child, key };
    let first = held[0].number();
    rows.iter()
        .rev()
        .find(|row| {
            let (written, (number, slot)) = row.position();
            written == key && number <= at && number >= first && held_visible(held, number, slot)
        })
        .map(reference_found)
}

/// The previous index's oldest version of `key` within `blocks` among `held`'s blocks.
fn reference_version_from(
    rows: &BTreeSet<Reference>,
    held: &[BlockOverlay],
    child: Option<&[u8]>,
    key: &[u8],
    blocks: RangeInclusive<u32>,
) -> Option<Found> {
    let key = crate::generation::KeyRef::Storage { child, key };
    let (first, last) = (held[0].number(), held[held.len() - 1].number());
    rows.iter()
        .find(|row| {
            let (written, (number, slot)) = row.position();
            written == key
                && blocks.contains(&number)
                && (first..=last).contains(&number)
                && held_visible(held, number, slot)
        })
        .map(reference_found)
}

/// The previous index's least key of `child` from `from` among every held row, with its
/// newest version `held` wrote at or below `at`, else its first version.
fn reference_next(
    rows: &BTreeSet<Reference>,
    held: &[BlockOverlay],
    child: Option<&[u8]>,
    from: Bound<&[u8]>,
    at: u32,
) -> Option<(Found, bool)> {
    let least = rows.iter().find_map(|row| match row.position().0 {
        crate::generation::KeyRef::Storage { child: written, key }
            if written == child
                && match from {
                    Bound::Included(from) => key >= from,
                    Bound::Excluded(from) => key > from,
                    Bound::Unbounded => true,
                } =>
        {
            Some(crate::generation::KeyRef::Storage { child: written, key })
        }
        crate::generation::KeyRef::Storage { child: _, key: _ }
        | crate::generation::KeyRef::Merkle(_) => None,
    })?;
    let versions = rows.iter().filter(|row| row.position().0 == least).collect::<Vec<_>>();
    let newest = versions.iter().rev().find(|row| {
        let (_, (number, slot)) = row.position();
        number <= at && held_visible(held, number, slot)
    });
    Some(match newest {
        Some(row) => (reference_found(row), true),
        None => (reference_found(versions[0]), false),
    })
}

fn handle(blocks: &[(Option<BlockOverlay>, Option<usize>, bool)], at: usize) -> &BlockOverlay {
    blocks[at].0.as_ref().unwrap()
}

/// Random imports with forks, retirements, releases, dropped handles and every held read:
/// the index answers each read as the previous index over the same rows did.
#[test]
fn held_reads_equal_the_previous_index() {
    let rows = Arc::new(NonCanonicalOverlay::unbounded());
    let mut reference = BTreeSet::new();
    let mut seed = 0x2545_F491_u32;
    let mut random = move |bound: u32| {
        seed ^= seed << 13;
        seed ^= seed >> 17;
        seed ^= seed << 5;
        seed % bound
    };
    let namespaces = [b":child_storage:default:a".to_vec(), b":child_storage:default:b".to_vec()];
    // Short keys, keys extending another, keys past a one-byte compact length, the empty key.
    let key = |byte: u32| match byte % 4 {
        0 => vec![0x50, byte as u8],
        1 => vec![0x50, byte as u8 - 1, 7],
        2 => [vec![0x50; 70], vec![byte as u8]].concat(),
        _ if byte == 3 => Vec::new(),
        _ => vec![0x50, byte as u8],
    };
    // Each block: its handle until dropped, its parent's position, and whether it is still
    // indexed.
    let mut blocks: Vec<(Option<BlockOverlay>, Option<usize>, bool)> = Vec::new();
    let mut checked = 0;
    for step in 0..400_u32 {
        let live = (0..blocks.len()).filter(|at| blocks[*at].2).collect::<Vec<_>>();
        let parent = if !live.is_empty() && random(8) != 0 {
            Some(live[random(live.len() as u32) as usize])
        } else {
            None
        };
        let number = match parent {
            Some(parent) => handle(&blocks, parent).number() + 1,
            None => 1,
        };
        let mut main = BTreeMap::new();
        for _ in 0..random(12) {
            let _ = main.insert(
                key(random(24)),
                if random(4) != 0 { Some(vec![step as u8]) } else { None },
            );
        }
        let mut children = Vec::new();
        for namespace in &namespaces {
            if random(3) == 0 {
                let mut written = BTreeMap::new();
                for _ in 0..random(6) {
                    let _ = written.insert(
                        key(random(24)),
                        if random(4) != 0 { Some(vec![step as u8]) } else { None },
                    );
                }
                children.push((namespace.clone(), written.into_iter().collect()));
            }
        }
        let merkle = match random(2) {
            0 => {
                vec![(
                    Key::Short(vec![0x50, step as u8].as_slice().into()),
                    Some(StorageBytes::inline(vec![1])),
                )]
            }
            _ => Vec::new(),
        };
        let changes = Arc::new(
            Changes::new(number, StateVersion::V1, main.into_iter().collect(), children, merkle)
                .unwrap(),
        );
        for index in crate::generation::storage_indices(&changes) {
            let _ = reference.insert(Reference(Arc::clone(&changes), index));
        }
        let overlay =
            BlockOverlay::new(Arc::clone(&rows), changes, crate::changes::Journal::default())
                .unwrap();
        blocks.push((Some(overlay), parent, true));
        if random(5) == 0 {
            let live = (0..blocks.len()).filter(|at| blocks[*at].2).collect::<Vec<_>>();
            let at = live[random(live.len() as u32) as usize];
            let changes = handle(&blocks, at).payload().unwrap();
            reference.retain(|row| !Arc::ptr_eq(&row.0, &changes));
            let parent = Some(at);
            match random(3) {
                0 => handle(&blocks, at).retire(),
                1 => handle(&blocks, at).release(),
                // A block no writer retired goes with its last handle, as one whose commit
                // never installed: only a leaf, so no chain holds it.
                _ if blocks.iter().all(|block| block.1 != parent) => blocks[at].0 = None,
                _ => handle(&blocks, at).retire(),
            }
            blocks[at].2 = false;
        }
        // A chain from a root to a random block, as a reader holds it.
        let kept = (0..blocks.len()).filter(|at| blocks[*at].0.is_some()).collect::<Vec<_>>();
        if kept.is_empty() {
            continue;
        }
        let mut chain = vec![kept[random(kept.len() as u32) as usize]];
        while let Some(parent) = blocks[*chain.last().unwrap()].1 {
            chain.push(parent);
        }
        chain.reverse();
        let start = random(chain.len() as u32) as usize;
        let held = chain[start..].iter().map(|at| handle(&blocks, *at).clone()).collect::<Vec<_>>();
        let last = held[held.len() - 1].number();
        assert_eq!(rows.len(), reference.len());
        for _ in 0..8 {
            let namespace = match random(3) {
                2 => None,
                at => Some(namespaces[at as usize].as_slice()),
            };
            let wanted = key(random(26));
            let at = random(last + 2);
            assert_eq!(
                held_version(&held, namespace, &wanted, at).map(found),
                reference_version(&reference, &held, namespace, &wanted, at),
                "held_version {namespace:?} {wanted:?} at {at}"
            );
            let from = random(last + 2);
            let to = from + random(4);
            assert_eq!(
                held_version_from(&held, namespace, &wanted, from..=to).map(found),
                reference_version_from(&reference, &held, namespace, &wanted, from..=to),
                "held_version_from {namespace:?} {wanted:?} {from}..={to}"
            );
            let bound = match random(3) {
                0 => Bound::Included(wanted.as_slice()),
                1 => Bound::Excluded(wanted.as_slice()),
                _ => Bound::Unbounded,
            };
            assert_eq!(
                held_next(&held, namespace, &bound, at, |_| true)
                    .map(|next| (found(next.version), next.visible)),
                reference_next(&reference, &held, namespace, bound, at),
                "held_next {namespace:?} {bound:?} at {at}"
            );
            checked += 1;
        }
    }
    assert!(checked > 3000, "{checked} reads");
}

fn journal_changes(number: u32, value_bytes: usize) -> Arc<Changes> {
    Arc::new(
        Changes::new(
            number,
            StateVersion::V1,
            vec![(vec![0x42; 36], Some(vec![number as u8; value_bytes]))],
            Vec::new(),
            Vec::new(),
        )
        .unwrap(),
    )
}

fn payloads(held: &[BlockOverlay]) -> Vec<Arc<Changes>> {
    held.iter().map(|block| block.payload().unwrap()).collect()
}

/// A merge over a held chain's blocks hands out, from any start and up to any end, each key
/// one of them wrote once, with its newest version, deletions included, as a map that
/// applies the blocks in order holds them.
#[test]
fn held_merge_takes_each_written_key_once_newest_first() {
    let rows = Arc::new(NonCanonicalOverlay::unbounded());
    let mut seed = 0x9E37_79B9_u32;
    let mut random = move || {
        seed ^= seed << 13;
        seed ^= seed >> 17;
        seed ^= seed << 5;
        seed
    };
    let mut chain = Vec::new();
    let mut applied = BTreeMap::new();
    for number in 1..=40_u32 {
        let mut main = BTreeMap::new();
        for _ in 0..random() % 24 {
            let key = vec![0x50, (random() % 64) as u8];
            let value = if random() % 4 != 0 { Some(vec![number as u8; 3]) } else { None };
            let _ = main.insert(key, value);
        }
        applied.extend(main.clone());
        let changes = Changes::new(
            number,
            StateVersion::V1,
            main.into_iter().collect(),
            Vec::new(),
            Vec::new(),
        )
        .unwrap();
        chain.push(
            BlockOverlay::new(
                Arc::clone(&rows),
                Arc::new(changes),
                crate::changes::Journal::default(),
            )
            .unwrap(),
        );
    }
    let payloads = payloads(&chain);
    let keys = applied.keys().cloned().collect::<Vec<_>>();
    let bounds = [Bound::Unbounded]
        .into_iter()
        .chain(
            keys.iter()
                .step_by(7)
                .flat_map(|key| [Bound::Included(key.clone()), Bound::Excluded(key.clone())]),
        )
        .collect::<Vec<_>>();
    for from in &bounds {
        for to in &bounds {
            let from = from.as_ref().map(Vec::as_slice);
            let to = to.as_ref().map(Vec::as_slice);
            let mut merge = HeldMerge::seeded(&payloads, None, &from);
            let mut merged = Vec::new();
            while let Some(ReadRow { key, value }) = merge.next(&payloads, &to) {
                merged.push((key, value.map(|value| value.bytes)));
            }
            let expected = if inverted(&from, &to) {
                Vec::new()
            } else {
                applied
                    .range::<[u8], _>((from, to))
                    .map(|(key, value)| (key.clone(), value.clone()))
                    .collect()
            };
            assert_eq!(merged, expected, "from {from:?} to {to:?}");
        }
    }
}

/// A merge reads every captured payload after the writer releases an older block.
#[test]
fn held_merge_keeps_captured_rows_after_release() {
    let rows = Arc::new(NonCanonicalOverlay::unbounded());
    let chain = (1..=3_u8)
        .map(|number| {
            let main = vec![
                (vec![0x50, 1], Some(vec![number])),
                (vec![0x50, number + 1], Some(vec![number])),
            ];
            let changes =
                Changes::new(u32::from(number), StateVersion::V1, main, Vec::new(), Vec::new())
                    .unwrap();
            BlockOverlay::new(
                Arc::clone(&rows),
                Arc::new(changes),
                crate::changes::Journal::default(),
            )
            .unwrap()
        })
        .collect::<Vec<_>>();
    let source = Lineage::new(chain.into_boxed_slice());
    let mut merge = HeldMerge::seeded(&source.payloads, None, &Bound::Unbounded);
    source.blocks[0].release();
    let mut merged = Vec::new();
    while let Some(ReadRow { key, value }) = merge.next(&source.payloads, &Bound::Unbounded) {
        merged.push((key, value.map(|value| value.bytes)));
    }
    assert_eq!(
        merged,
        [
            (vec![0x50, 1], Some(vec![3])),
            (vec![0x50, 2], Some(vec![1])),
            (vec![0x50, 3], Some(vec![2])),
            (vec![0x50, 4], Some(vec![3]))
        ]
    );
}

/// A held cursor selects from its own chain's blocks: it answers, newest version first,
/// while the store's held index is write-locked and holds many other blocks' keys.
#[test]
#[expect(
    clippy::disallowed_methods,
    reason = "the test owns the reader thread that seeks while the index is write-locked."
)]
fn held_cursor_takes_no_index_guard() {
    let rows = Arc::new(NonCanonicalOverlay::unbounded());
    let _foreign = (1..=64_u32)
        .map(|number| {
            let main = (0..256_u16)
                .map(|key| ([&[0x41][..], &key.to_be_bytes()].concat(), Some(vec![1])))
                .collect();
            BlockOverlay::new(
                Arc::clone(&rows),
                Arc::new(
                    Changes::new(number, StateVersion::V1, main, Vec::new(), Vec::new()).unwrap(),
                ),
                crate::changes::Journal::default(),
            )
            .unwrap()
        })
        .collect::<Vec<_>>();
    let chain = Arc::new(vec![
        BlockOverlay::new(
            Arc::clone(&rows),
            journal_changes(65, 8),
            crate::changes::Journal::default(),
        )
        .unwrap(),
        BlockOverlay::new(
            Arc::clone(&rows),
            journal_changes(66, 8),
            crate::changes::Journal::default(),
        )
        .unwrap(),
    ]);
    let payloads = payloads(&chain);
    let guard = rows.rows.write();
    let (send, receive) = mpsc::sync_channel(1);
    std::thread::scope(|scope| {
        let _ = scope.spawn(|| {
            let run = HeldMerge::seeded(&payloads, None, &Bound::Unbounded)
                .next(&payloads, &Bound::Unbounded)
                .map(|step| (step.value.unwrap().bytes[0], step.key));
            send.send(run).unwrap();
        });
        let found = receive.recv_timeout(Duration::from_secs(30));
        drop(guard);
        assert_eq!(found.unwrap(), Some((66, vec![0x42; 36])));
    });
}

/// A generation's version scan visits only its own blocks' versions of a key, though another
/// generation's blocks wrote the same key into the same held index, and stops at a break.
#[test]
fn generation_versions_stay_within_their_blocks() {
    let rows = Arc::new(NonCanonicalOverlay::unbounded());
    let older = crate::generation::Generation::new(Arc::new(event_listener::Event::new()));
    let newer = crate::generation::Generation::new(Arc::new(event_listener::Event::new()));
    let held = |numbers: RangeInclusive<u32>| {
        numbers
            .map(|number| {
                BlockOverlay::new(
                    Arc::clone(&rows),
                    journal_changes(number, 8),
                    crate::changes::Journal::default(),
                )
                .unwrap()
            })
            .collect::<Vec<_>>()
    };
    older.install(&older.prepare(&held(1..=4)));
    newer.install(&newer.prepare(&held(5..=8)));
    let key = [0x42; 36].as_slice();
    let mut visited = Vec::new();
    let _ = newer
        .versions(None, key, 0..=u32::MAX, |number, _| {
            visited.push(number);
            Ok(ControlFlow::Continue(()))
        })
        .unwrap();
    assert_eq!(visited, [5, 6, 7, 8]);
    let mut first = Vec::new();
    let _ = older
        .versions(None, key, 2..=u32::MAX, |number, _| {
            first.push(number);
            Ok(ControlFlow::Break(()))
        })
        .unwrap();
    assert_eq!(first, [2]);
}

#[test]
fn held_versions_own_only_their_changes_and_index() {
    let mut observations = Vec::new();
    for keep in [false, true] {
        for value_bytes in [64, 4096] {
            let rows = Arc::new(NonCanonicalOverlay::unbounded());
            let mut roots: Vec<BlockOverlay> = Vec::new();
            let mut shared = true;
            let mut weak = Vec::new();
            for number in 1..=128 {
                let changes = journal_changes(number, value_bytes);
                weak.push(Arc::downgrade(&changes));
                let row = changes.main().row(0).0.as_ptr();
                let value = changes.main().row(0).1.unwrap().as_ptr();
                let next = BlockOverlay::new(
                    Arc::clone(&rows),
                    changes.clone(),
                    crate::changes::Journal::default(),
                )
                .unwrap();
                let index = next.0.rows.rows.read();
                let (stored, position) =
                    index.iter().find(|key| Arc::ptr_eq(&key.changes, &changes)).unwrap().found();
                shared &= Arc::ptr_eq(&stored, &changes)
                    && matches!(crate::generation::key(&stored, position),
                        crate::generation::KeyRef::Storage { child: _, key } if key.as_ptr() == row)
                    && crate::generation::value(&stored, position)
                        .is_some_and(|stored| stored.bytes.as_ptr() == value);
                drop((index, stored, changes));
                if !keep {
                    roots.clear();
                }
                roots.push(next);
                if [8, 32, 128].contains(&number) {
                    let count = if keep { number as usize } else { 1 };
                    let live = weak.iter().filter(|changes| changes.strong_count() > 0).count();
                    observations.push((
                        keep,
                        value_bytes,
                        number,
                        count,
                        live,
                        roots.last().unwrap().0.rows.rows.read().len(),
                        shared,
                    ));
                }
            }
            drop(roots);
            let live = weak.iter().filter(|changes| changes.strong_count() > 0).count();
            observations.push((keep, value_bytes, 0, 0, live, 0, shared));
        }
    }
    for (keep, value_bytes, blocks, versions, live, rows, shared) in &observations {
        eprintln!(
            "journal keep={keep} value_bytes={value_bytes} blocks={blocks} expected_versions={versions} live_changes={live} observed_versions={rows} expected_shared=true observed_shared={shared}"
        );
    }
    assert!(
        observations.iter().all(|(_, _, blocks, versions, live, rows, shared)| versions == live
            && (*blocks == 0 || versions == rows)
            && *shared)
    );
}

#[test]
fn held_searches_read_the_newest_captured_version_first() {
    let mut observations = Vec::new();
    let mut ranges = Vec::new();
    for blocks in [8, 32, 128] {
        let rows = Arc::new(NonCanonicalOverlay::unbounded());
        let mut roots: Vec<BlockOverlay> = Vec::new();
        for number in 1..=2 * blocks {
            let root = BlockOverlay::new(
                Arc::clone(&rows),
                journal_changes(number, 64),
                crate::changes::Journal::default(),
            )
            .unwrap();
            roots.push(root);
        }
        let foreign = journal_changes(blocks, 64);
        let (mut main, children, merkle) = foreign.parts();
        main[0].1 = Some(vec![0xFE; 64]);
        let foreign =
            Arc::new(Changes::new(blocks, foreign.version(), main, children, merkle).unwrap());
        let _sibling =
            BlockOverlay::new(Arc::clone(&rows), foreign, crate::changes::Journal::default())
                .unwrap();
        let child = ChildInfo::new_default(b"absent");
        for at in [1, blocks / 2, blocks] {
            let held = Arc::new(roots[..at as usize].to_vec());
            for child in [None, Some(&child)] {
                for byte in [0x41, 0x42, 0x43] {
                    let point =
                        held_version(&held, child.map(ChildInfo::storage_key), &[byte; 36], at)
                            .map(|(changes, index)| {
                                (
                                    changes.number(),
                                    crate::generation::value(&changes, index)
                                        .unwrap()
                                        .bytes
                                        .to_vec(),
                                )
                            });
                    let expected = if child.is_none() && byte == 0x42 {
                        Some((at, vec![at as u8; 64]))
                    } else {
                        None
                    };
                    observations.push((blocks, at, child.is_some(), byte, expected, point));
                }
            }
            let payloads = payloads(&held);
            let mut merge = HeldMerge::seeded(&payloads, None, &Bound::Unbounded);
            let step = merge.next(&payloads, &Bound::Unbounded).unwrap();
            let number = u32::from(step.value.unwrap().bytes[0]);
            let end = merge.next(&payloads, &Bound::Unbounded).is_none();
            ranges.push((blocks, at, number, end));
        }
    }
    for (blocks, at, child, byte, expected, point) in &observations {
        eprintln!(
            "held-search blocks={blocks} written_blocks={} captured={at} child={child} key_byte={byte} expected={expected:?} observed={point:?}",
            2 * blocks
        );
    }
    eprintln!(
        "held-range (blocks,captured,observed_version,observed_end)={ranges:?}; expected_version=captured expected_end=true"
    );
    assert!(
        ranges.iter().all(|(_, at, number, end)| at == number && *end),
        "all ranges: {ranges:?}"
    );
    assert!(
        observations.iter().all(|(_, _, _, _, expected, point)| expected == point),
        "all point observations: {observations:?}"
    );
}

#[test]
fn cache_miss_rebuilds_path() {
    let directory = tempfile::tempdir().unwrap();
    let entry = [0x11; 32];
    let rows: Vec<_> = (0u32..4096)
        .map(|index| {
            let key = [&entry[..], &sp_crypto_hashing::blake2_128(&index.to_le_bytes())].concat();
            (key, vec![index as u8; 4])
        })
        .collect();
    let mut sdk = sp_state_machine::new_in_mem::<BlakeTwo256>();
    sdk.insert(
        vec![(None, rows.iter().map(|(key, value)| (key.clone(), Some(value.clone()))).collect())],
        StateVersion::V1,
    );
    let header = Header {
        number: 1,
        parent_hash: H256::zero(),
        state_root: *sdk.root(),
        extrinsics_root: H256::zero(),
        digest: Default::default(),
    };
    let hard_forks = [spec::fork(0, (header.hash(), header.number))];
    let store = open(directory.path(), &hard_forks);
    let finalized = store
        .chain()
        .authority_set()
        .advance(core::slice::from_ref(&header), None)
        .unwrap()
        .unwrap();
    let _ = {
        let _import = store.import_lock().write();
        store.bootstrap(
            rows.iter().map(|(key, value)| {
                Ok(crate::Row {
                    child: None,
                    key: key.clone(),
                    value: StorageBytes::inline(value.clone()),
                })
            }),
            &finalized,
            None,
        )
    }
    .unwrap();
    // reason: the entry's standalone trie holds every node below the entry with its position.
    let mut reference = MemoryDB::<BlakeTwo256>::default();
    let relative: Vec<_> = rows
        .iter()
        .map(|(key, value)| RawRow {
            key: key[32..].to_vec(),
            value: StorageBytes::inline(value.clone()),
        })
        .collect();
    let mut sorted = relative.clone();
    sorted.sort_unstable_by(|left, right| left.key.cmp(&right.key));
    let root = merkle::rebuild(&mut reference, &sorted).unwrap();
    let trie = TrieDBBuilder::<LayoutV1<BlakeTwo256>>::new(&reference, &root).build();
    for depth in 1..=3 {
        let (path, hash, encoded) = TrieDBNodeIterator::new(&trie)
            .unwrap()
            .map(Result::unwrap)
            .find_map(|(path, hash, node)| {
                if path.len() == depth {
                    Some((path, hash.unwrap(), node.data().to_vec()))
                } else {
                    None
                }
            })
            .unwrap();
        let state = store.state().unwrap();
        crate::nodes::tests::clear(&state.flat().cache);
        let (bytes, nibble) = path.as_prefix();
        let prefix = [&entry[..], bytes].concat();
        assert_eq!(state.flat().node(None, &hash, &(&prefix, nibble)).unwrap(), Some(encoded));
        let rebuilt = crate::nodes::tests::snapshot(store.nodes()).0.keys().len();
        // reason: a subtrie holds fewer than two nodes per row; the main trie adds a few.
        assert!(
            rebuilt <= 2 * 4096 / 16usize.pow(depth as u32) + 16,
            "depth {depth} rebuilt {rebuilt} nodes"
        );
        assert!(store.nodes().get(&hash).is_some());
    }
}

/// The rpc-spec-v2 storage iteration: one state yields keys lazily, a second state taken per
/// key reads each value, and a bounded channel pauses it between items. The next block commits
/// while it is paused, and a state held across that commit still reads its own head.
#[test]
#[expect(
    clippy::disallowed_methods,
    reason = "detached threads let the timeouts fail the test where joined threads would hang on the deadlock under test, and the test supplies each commit's time."
)]
fn sdk_iteration_survives_commit() {
    let directory = tempfile::tempdir().unwrap();
    let child = ChildInfo::new_default(b"child");
    let key = |name: &str| format!("k-{name}").into_bytes();
    let mut sdk = sp_state_machine::new_in_mem::<BlakeTwo256>();
    sdk.insert(
        vec![(
            None,
            vec![(
                sp_storage::well_known_keys::CODE.to_vec(),
                Some(crate::store::tests::runtime_code()),
            )],
        )],
        StateVersion::V1,
    );
    let pairs = |sdk: &sp_state_machine::InMemoryBackend<BlakeTwo256>,
                 child: Option<&ChildInfo>| {
        let mut args = IterArgs::default();
        args.child_info = child.cloned();
        sdk.pairs(args).unwrap().map(Result::unwrap).collect::<BTreeMap<_, _>>()
    };
    // Block 2 writes two keys into the overlay; block 3 rewrites an overlay key, deletes
    // another, changes a flat key and inserts a new one, in both tries.
    let blocks = [
        ["a", "b", "c", "d", "e"].map(|name| (key(name), Some(name.as_bytes().to_vec()))).to_vec(),
        vec![(key("b"), Some(b"two".to_vec())), (key("c"), Some(b"two".to_vec()))],
        vec![
            (key("a"), Some(b"three".to_vec())),
            (key("b"), Some(b"three".to_vec())),
            (key("c"), None),
            (key("f"), Some(b"three".to_vec())),
        ],
    ];
    let mut headers = Vec::new();
    let mut expected = Vec::new();
    for (index, changes) in blocks.iter().enumerate() {
        sdk.insert(
            vec![(None, changes.clone()), (Some(child.clone()), changes.clone())],
            StateVersion::V1,
        );
        let number = index as u32 + 1;
        headers.push(Header {
            number,
            #[expect(
                clippy::disallowed_methods,
                reason = "a test chain's first header has the zero parent, as the SDK's genesis block builder sets genesis's"
            )]
            parent_hash: headers.last().map_or(H256::zero(), |parent: &Header| parent.hash()),
            state_root: *sdk.root(),
            extrinsics_root: BlakeTwo256::ordered_trie_root(Vec::new(), StateVersion::V1),
            digest: Default::default(),
        });
        expected.push((pairs(&sdk, None), pairs(&sdk, Some(&child))));
    }
    let hard_forks = headers
        .iter()
        .enumerate()
        .map(|(index, header)| spec::fork(index as u64, (header.hash(), header.number)))
        .collect::<Vec<_>>();
    let store = open(directory.path(), &hard_forks);
    let mut authority = store.chain().authority_set();
    let mut finalized = headers
        .iter()
        .map(|header| authority.advance(core::slice::from_ref(header), None).unwrap().unwrap());
    let rows = expected[0]
        .0
        .iter()
        .map(|(key, value)| {
            Ok(crate::Row {
                child: None,
                key: key.clone(),
                value: StorageBytes {
                    hashed: hashed(StateVersion::V1, value.len()),
                    bytes: value.clone(),
                },
            })
        })
        .chain(expected[0].1.iter().map(|(key, value)| {
            Ok(crate::Row {
                child: Some(child.clone()),
                key: key.clone(),
                value: StorageBytes::inline(value.clone()),
            })
        }))
        .collect::<Vec<_>>();
    let _ = {
        let _import = store.import_lock().write();
        store.bootstrap(rows.into_iter(), &finalized.next().unwrap(), None)
    }
    .unwrap();
    let commit =
        |store: &Store, header: &Header, changes: &[(Vec<u8>, Option<Vec<u8>>)], finalized| {
            let _import = store.import_lock().write();
            store.commit(
                crate::Candidate {
                    changes: Unfinalized::new(
                        header.clone(),
                        changes.to_vec(),
                        vec![(child.storage_key().to_vec(), changes.to_vec())],
                        StateVersion::V1,
                        crate::Parents::seeded(crate::SeedableRandomState::fixed()),
                    ),
                    body: shukuzo_test_support::history::empty_body(),
                    version: StateVersion::V1,
                },
                &finalized,
            )
        };
    {
        let _closing = store.import_lock().upgradable_read();
        assert_eq!(store.close().unwrap(), Some(1..=1));
    }
    let _ = commit(&store, &headers[1], &blocks[1], finalized.next().unwrap()).unwrap();
    {
        let _closing = store.import_lock().upgradable_read();
        assert_eq!(store.close().unwrap(), Some(2..=2));
    }

    let held = store.state().unwrap();
    let (items, received) = mpsc::sync_channel(1);
    let iterating = Arc::clone(&store);
    let iteration = std::thread::spawn(move || {
        let keys = iterating.state().unwrap();
        let mut last = b"k-".to_vec();
        while let Some(next) = keys.next_storage_key(&last).unwrap() {
            if !next.starts_with(b"k-") {
                break;
            }
            let value = iterating.state().unwrap().storage(&next).unwrap();
            if items.send((next.clone(), value)).is_err() {
                break;
            }
            last = next;
        }
    });
    let first = received.recv_timeout(Duration::from_secs(10)).unwrap();
    let (header, changes, last) =
        (headers[2].clone(), blocks[2].clone(), finalized.next().unwrap());
    let (done, committed) = mpsc::sync_channel(1);
    let committing = Arc::clone(&store);
    let child_key = child.clone();
    let _ = std::thread::spawn(move || {
        let _import = committing.import_lock().write();
        done.send(committing.commit(
            crate::Candidate {
                changes: Unfinalized::new(
                    header,
                    changes.clone(),
                    vec![(child_key.storage_key().to_vec(), changes)],
                    StateVersion::V1,
                    crate::Parents::seeded(crate::SeedableRandomState::fixed()),
                ),
                body: shukuzo_test_support::history::empty_body(),
                version: StateVersion::V1,
            },
            &last,
        ))
        .unwrap();
    });
    let _ = committed
        .recv_timeout(Duration::from_secs(10))
        .expect("the import commit waits for a paused storage iteration")
        .unwrap();
    let mut yielded = vec![first];
    loop {
        match received.recv_timeout(Duration::from_secs(10)) {
            Ok(item) => yielded.push(item),
            Err(mpsc::RecvTimeoutError::Disconnected) => break,
            Err(mpsc::RecvTimeoutError::Timeout) => panic!("the storage iteration stalled"),
        }
    }
    iteration.join().unwrap();
    // reason: the iteration's own state fixes its keys at block 2; each value is read by a
    // state taken before or after block 3.
    let at = |block: usize, key: &[u8]| expected[block].0.get(key).cloned();
    assert_eq!(
        yielded.iter().map(|(key, _)| key.clone()).collect::<Vec<_>>(),
        expected[1].0.keys().filter(|key| key.starts_with(b"k-")).cloned().collect::<Vec<_>>()
    );
    for (key, value) in &yielded {
        assert!(*value == at(1, key) || *value == at(2, key), "{key:?} {value:?}");
    }
    let read = |state: &BlockTrie<FlatStorage>| {
        let bounds = (Bound::Unbounded, Bound::Unbounded);
        let top = state
            .flat()
            .owned_rows(None, &bounds)
            .unwrap()
            .map(|row| {
                let (key, StorageBytes { hashed: _, bytes: value }) = row.unwrap();
                (key.clone(), value.clone())
            })
            .collect::<BTreeMap<_, _>>();
        let children = state
            .flat()
            .owned_rows(Some(&child), &bounds)
            .unwrap()
            .map(|row| {
                let (key, StorageBytes { hashed: _, bytes: value }) = row.unwrap();
                (key.clone(), value.clone())
            })
            .collect::<BTreeMap<_, _>>();
        (top, children)
    };
    assert_eq!(read(&held), expected[1]);
    assert_eq!(held.merkle().unwrap().root(), headers[1].state_root);
    for name in ["a", "b", "c", "f"] {
        assert_eq!(held.storage(&key(name)).unwrap(), at(1, &key(name)));
        assert_eq!(
            held.child_storage(&child, &key(name)).unwrap(),
            expected[1].1.get(&key(name)).cloned()
        );
    }
    assert_eq!(
        held.next_storage_key(&key("e")).unwrap(),
        expected[1].0.range(key("e")..).nth(1).map(|(key, _)| key.clone())
    );
    let head = store.state().unwrap();
    assert_eq!(read(&head), expected[2]);
    assert_eq!(head.merkle().unwrap().root(), headers[2].state_root);
}

/// Runs one block's storage operations through the SDK `Ext` over `backend`, as block
/// execution does: writes and deletions in every trie, `clear_prefix` in the main trie and
/// in children, whole child-trie deletion, and the roots the runtime computes last.
#[expect(
    clippy::let_underscore_must_use,
    reason = "the removal counts are the SDK's limit report; the SDK reference recomputes the state they leave"
)]
fn execute<B: Backend<BlakeTwo256>>(
    backend: &B,
    children: &[ChildInfo],
    salt: &[u8],
    version: StateVersion,
) -> sp_state_machine::StorageChanges<BlakeTwo256> {
    let mut overlay = OverlayedChanges::<BlakeTwo256>::default();
    let mut ext = Ext::new(&mut overlay, backend, None);
    let top = top();
    for key in &top {
        match choice(key, salt, 8) {
            0 => ext.place_storage(key.clone(), None),
            1 => ext.place_storage(key.clone(), Some(value(key, salt))),
            // reason: a new key under the key, which a short key's node becomes a branch over.
            2 => ext.place_storage([key, salt].concat(), Some(value(key, b"new"))),
            _ => {}
        }
    }
    let prefix = match choice(salt, b"prefix", 3) {
        0 => vec![0x26; 32],
        1 => vec![0x10; 31],
        _ => top[usize::from(choice(salt, b"entry", 64))][..32].to_vec(),
    };
    let _: MultiRemovalResults = ext.clear_prefix(&prefix, None, None);
    let limited = top.last().unwrap()[..32].to_vec();
    let _: MultiRemovalResults = ext.clear_prefix(&limited, Some(3), None);
    for child in children {
        let keys = child_keys(child);
        match choice(&[salt, child.storage_key()].concat(), b"kill", 5) {
            // reason: a child trie deleted whole leaves no root in the main trie.
            0 => {
                let _: MultiRemovalResults = ext.kill_child_storage(child, None, None);
                continue;
            }
            1 => {
                let _: MultiRemovalResults = ext.kill_child_storage(child, Some(4), None);
            }
            2 => {
                let _: MultiRemovalResults =
                    ext.clear_child_prefix(child, &keys[keys.len() / 2][..1], None, None);
            }
            3 => {
                let _: MultiRemovalResults = ext.kill_child_storage(child, None, None);
                ext.place_child_storage(child, b"again".to_vec(), Some(value(b"again", salt)));
            }
            _ => {}
        }
        for key in &keys {
            let salt = [salt, child.storage_key()].concat();
            match choice(key, &salt, 9) {
                0 => ext.place_child_storage(child, key.clone(), None),
                1 => ext.place_child_storage(child, key.clone(), Some(value(key, &salt))),
                2 => ext.place_child_storage(
                    child,
                    [key, &salt[..]].concat(),
                    Some(value(key, b"new")),
                ),
                _ => {}
            }
        }
    }
    if choice(salt, b"child root", 2) == 0 {
        let _ = ext.child_storage_root(&children[0], version);
    }
    let _ = ext.storage_root(version);
    let mut changes = overlay.drain_storage_changes(backend, version).unwrap();
    changes.child_storage_changes.sort();
    changes
}

/// Blocks on competing parents above a finalized head with an unclosed block: each block's
/// operations run through `Ext` over the SDK `InMemoryBackend` and over the `BlockTrie` at its
/// parent, which must yield the same changes and root, and the `BlockTrie` at each block must
/// read, iterate and compute roots as the SDK's post-state does.
#[test]
fn unfinalized_merge_matches_ext() {
    let children = [
        ChildInfo::new_default(b"child"),
        ChildInfo::new_default(&[0x10; 40]),
        ChildInfo::new_default(b"doomed"),
        ChildInfo::new_default(b"born"),
    ];
    let mut sdk = sp_state_machine::new_in_mem::<BlakeTwo256>();
    sdk.insert(
        vec![(
            None,
            vec![(
                sp_storage::well_known_keys::CODE.to_vec(),
                Some(crate::store::tests::runtime_code()),
            )],
        )],
        StateVersion::V1,
    );
    let initial = core::iter::once((
        None,
        top()
            .into_iter()
            .map(|key| {
                let value = value(&key, b"base");
                (key, Some(value))
            })
            .collect(),
    ))
    .chain(children[..3].iter().map(|child| {
        (
            Some(child.clone()),
            child_keys(child)
                .into_iter()
                .map(|key| {
                    let value = value(&key, b"base");
                    (key, Some(value))
                })
                .collect::<Vec<_>>(),
        )
    }))
    .collect::<Vec<_>>();
    sdk.insert(initial.clone(), StateVersion::V1);
    let first = Header {
        number: 1,
        parent_hash: H256::zero(),
        state_root: *sdk.root(),
        extrinsics_root: H256::zero(),
        digest: Default::default(),
    };
    let bootstrap = rows!(crate, &sdk, &children[..3], StateVersion::V1);
    let finalized_changes = initial
        .iter()
        .map(|(child, written)| {
            let changed = written
                .iter()
                .filter_map(|(key, _)| match choice(key, b"finalized", 4) {
                    0 => Some((key.clone(), None)),
                    1 => Some((key.clone(), Some(value(key, b"finalized")))),
                    _ => None,
                })
                .collect::<Vec<_>>();
            (child.clone(), changed)
        })
        .collect::<Vec<_>>();
    sdk.insert(finalized_changes.clone(), StateVersion::V0);
    let second = Header {
        number: 2,
        parent_hash: first.hash(),
        state_root: *sdk.root(),
        extrinsics_root: BlakeTwo256::ordered_trie_root(Vec::new(), StateVersion::V1),
        digest: Default::default(),
    };
    let directory = tempfile::tempdir().unwrap();
    let forks = [&first, &second]
        .into_iter()
        .enumerate()
        .map(|(index, header)| spec::fork(index as u64, (header.hash(), header.number)))
        .collect::<Vec<_>>();
    let store = open(directory.path(), &forks);
    let mut authority = store.chain().authority_set();
    let finalized = authority.advance(core::slice::from_ref(&first), None).unwrap().unwrap();
    let _ = {
        let _import = store.import_lock().write();
        store.bootstrap(bootstrap.into_iter(), &finalized, None)
    }
    .unwrap();
    {
        let _closing = store.import_lock().upgradable_read();
        assert_eq!(store.close().unwrap(), Some(1..=1));
    }
    let finalized = authority.advance(core::slice::from_ref(&second), None).unwrap().unwrap();
    let (top_changes, child_changes): (Vec<_>, Vec<_>) =
        finalized_changes.into_iter().partition(|(child, _)| child.is_none());
    let _ = {
        let _import = store.import_lock().write();
        store.commit(
            crate::Candidate {
                changes: Unfinalized::new(
                    second.clone(),
                    top_changes.into_iter().flat_map(|(_, changes)| changes).collect(),
                    child_changes
                        .into_iter()
                        .map(|(child, changes)| (child.unwrap().storage_key().to_vec(), changes))
                        .collect(),
                    StateVersion::V0,
                    crate::Parents::seeded(crate::SeedableRandomState::fixed()),
                ),
                body: shukuzo_test_support::history::empty_body(),
                version: StateVersion::V0,
            },
            &finalized,
        )
    }
    .unwrap();

    // Each block names its parent, `None` for the finalized head: A and E compete for the
    // head, B and C for A, and D extends B.
    let tree: [(Option<usize>, &[u8], StateVersion); 5] = [
        (None, b"a", StateVersion::V1),
        (Some(0), b"b", StateVersion::V0),
        (Some(0), b"c", StateVersion::V1),
        (Some(1), b"d", StateVersion::V1),
        (None, b"e", StateVersion::V0),
    ];
    let chain = |mut block: Option<usize>| {
        let mut chain = BTreeSet::new();
        while let Some(index) = block {
            let _ = chain.insert(index);
            block = tree[index].0;
        }
        chain
    };
    let mut blocks: Vec<Materialized> = Vec::new();
    let mut references = Vec::new();
    for (index, (parent, salt, version)) in tree.into_iter().enumerate() {
        let (reference, header) = match parent {
            Some(parent) => (&references[parent], &blocks[parent].header),
            None => (&sdk, &second),
        };
        let parent_header = header.clone();
        let parent_reference: sp_state_machine::InMemoryBackend<BlakeTwo256> = reference.clone();
        let ancestors = chain(parent);
        let state = store
            .state()
            .unwrap()
            .above(
                &blocks
                    .iter()
                    .enumerate()
                    .filter(|(index, _)| ancestors.contains(index))
                    .map(|(_, block)| block)
                    .collect::<Vec<_>>(),
            )
            .unwrap();
        let expected = execute(&parent_reference, &children, salt, version);
        let actual = execute(&state, &children, salt, version);
        assert_eq!(
            (
                &actual.main_storage_changes,
                &actual.child_storage_changes,
                actual.transaction_storage_root
            ),
            (
                &expected.main_storage_changes,
                &expected.child_storage_changes,
                expected.transaction_storage_root
            ),
            "block {index}"
        );
        let mut post = parent_reference;
        post.apply_transaction(expected.transaction_storage_root, expected.transaction);
        references.push(post);
        blocks.push(
            Materialized::new(
                &state,
                Unfinalized::new(
                    Header {
                        number: parent_header.number + 1,
                        parent_hash: parent_header.hash(),
                        state_root: expected.transaction_storage_root,
                        extrinsics_root: H256::from([index as u8; 32]),
                        digest: Default::default(),
                    },
                    expected.main_storage_changes,
                    expected.child_storage_changes,
                    version,
                    crate::Parents::seeded(crate::SeedableRandomState::fixed()),
                ),
            )
            .unwrap(),
        );
    }
    // reason: the operations delete some child trie whole on some fork.
    assert!(references.iter().any(|reference| {
        children.iter().any(|child| {
            reference.storage(child.prefixed_storage_key().as_slice()).unwrap().is_none()
        })
    }));
    for (index, reference) in references.iter().enumerate() {
        let ancestors = chain(Some(index));
        let state = store
            .state()
            .unwrap()
            .above(
                &blocks
                    .iter()
                    .enumerate()
                    .filter(|(index, _)| ancestors.contains(index))
                    .map(|(_, block)| block)
                    .collect::<Vec<_>>(),
            )
            .unwrap();
        assert_eq!(state.merkle().unwrap().root(), *reference.root(), "block {index}");
        let keys = core::iter::once(None)
            .chain(children.iter().cloned().map(Some))
            .map(|child| {
                let mut args = IterArgs::default();
                args.child_info = child.clone();
                let keys = reference.keys(args).unwrap().map(Result::unwrap).collect();
                (child, keys)
            })
            .collect::<BTreeMap<_, BTreeSet<_>>>();
        compare(&state, reference, &children, &keys);
    }
    let _ = store.state().unwrap().above(&[&blocks[3]]).unwrap_err();
}

impl BlockOverlay {
    pub(crate) fn reached(&self, point: OverlayEvent) {
        reach(&self.0.rows, point);
    }
}
