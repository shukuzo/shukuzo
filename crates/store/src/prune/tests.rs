use core::num::NonZeroU32;
use core::ops::RangeInclusive;
use core::time::Duration;
use std::collections::BTreeMap;
use std::path::Path;
use std::sync::{Arc, mpsc};
use std::{fs, thread};

use parity_scale_codec::Encode as _;
use rayon::ThreadPoolBuilder;
use redb::{ReadableDatabase as _, ReadableTable as _, ReadableTableMetadata as _};
use shukuzo_core::merkle::{Entry, RawRow, StorageBytes};
use shukuzo_test_support::{runtime, spec};
use sp_core::H256;
use sp_state_machine::Backend as _;
use sp_storage::well_known_keys::{CODE, DEFAULT_CHILD_STORAGE_KEY_PREFIX};

use crate::availability::tests::same;
use crate::block::BLOCKS;
use crate::file::{self, File, Kind, READ_BYTES, raw};
use crate::pruning::Pruning;
use crate::store::{FILES, RESUME};
use crate::{ErrorKind, Store, StoreError};

/// The catalogue revision changes left for this thread's prunes to commit, one between each
/// selection and its transaction; none until a test sets them.
pub(crate) fn change_revisions() -> Arc<parking_lot::Mutex<u32>> {
    let left = Arc::new(parking_lot::Mutex::new(0));
    let changing = Arc::clone(&left);
    let _ = crate::probe::tests::on(move |site, _| {
        if let crate::probe::Site::PruneSelected(crate::probe::Seen(store)) = site {
            let mut left = changing.lock();
            if *left > 0 {
                *left -= 1;
                let write = store.core().db.begin_write().unwrap();
                crate::store::catalogue_changed(
                    &mut write.open_table(crate::store::CATALOGUE_REVISION).unwrap(),
                )
                .unwrap();
                store.commit_flushed(write, store.core().facts()).unwrap();
            }
        }
        crate::probe::tests::Hooked::Again
    });
    left
}

/// Holds this thread's next prune before it publishes: it sends on `entered`, then waits on
/// `proceed`.
pub(crate) fn hold_publication(entered: mpsc::SyncSender<()>, proceed: mpsc::Receiver<()>) {
    crate::probe::tests::once(crate::probe::Site::PrunePublishing, move || {
        entered.send(()).unwrap();
        proceed.recv().unwrap();
    });
}

fn chain() -> crate::chain::Request {
    crate::chain::tests::chain_with_blocks_per_file(
        &[spec::fork(0, (header(8196).hash(), 8196))],
        4096,
    )
}

fn open(path: &Path, blocks: Option<NonZeroU32>) -> Arc<Store> {
    Store::open(
        path,
        chain(),
        Vec::new(),
        Some(Pruning { states: blocks, blocks }),
        crate::Resources {
            hasher: crate::SeedableRandomState::fixed(),
            pools: crate::Pools {
                state: Arc::new(ThreadPoolBuilder::new().num_threads(1).build().unwrap()),
                closing: Arc::new(ThreadPoolBuilder::new().num_threads(1).build().unwrap()),
                effects: crate::sync::testing::observed,
            },
            budgets: crate::Budgets { cache_bytes: 64 << 20 },
        },
        None,
        &crate::testing::RANDOMNESS,
    )
    .unwrap()
}

fn recent(count: u32) -> Option<NonZeroU32> {
    Some(NonZeroU32::new(count).unwrap())
}

/// The runtime the seeded chain runs: the store prepares the code of its head at open.
fn seeded_code() -> Vec<u8> {
    runtime::module(&[("Core_version", runtime::version("pruned", 1, 1, &[("Core", 4)]).encode())])
}

/// The value of `key` in every seeded state.
fn value(key: &[u8]) -> Vec<u8> {
    if key == CODE { seeded_code() } else { b"value".to_vec() }
}

fn header(number: u32) -> shukuzo_core::block::Header {
    use sp_runtime::traits::{BlakeTwo256, Hash as _};
    let rows = [CODE, b"a", b"b"]
        .map(|key| RawRow { key: key.to_vec(), value: StorageBytes::inline(value(key)) });
    let root =
        shukuzo_core::merkle::rebuild(&mut sp_trie::MemoryDB::<BlakeTwo256>::default(), &rows)
            .unwrap();
    shukuzo_core::block::Header {
        number,
        parent_hash: H256::zero(),
        state_root: root,
        extrinsics_root: BlakeTwo256::ordered_trie_root(Vec::new(), sp_storage::StateVersion::V0),
        digest: Default::default(),
    }
}

/// Moves `store`'s committed and finalized heads to the seeded header `number`.
fn head(store: &Store, number: u32) {
    let write = store.core().db.begin_write().unwrap();
    let mut resume = write.open_table(RESUME).unwrap();
    for row in [crate::store::COMMITTED, crate::store::FINALIZED] {
        let _ = resume.insert(row, (number, header(number).hash().0)).unwrap();
    }
    drop(resume);
    store.commit_flushed(write, store.core().facts()).unwrap();
    store.replace_authorities(finalized_through(store, number));
}

/// `store`'s authority set with its finalized head at the seeded header `number`.
fn finalized_through(store: &Store, number: u32) -> crate::finality::AuthoritySet {
    crate::finality::tests::finalized_at(store.authority_set(), &header(number))
}

fn seed(store: &Store) {
    let mut authorities = store.authority_set();
    let finalized = authorities.advance(&[header(8196)], None).unwrap().unwrap();
    crate::store::tests::stated(store, |write| {
        for key in [CODE, b"a", b"b"] {
            crate::state::flat::tests::insert(
                write,
                crate::state::flat::MAIN,
                key,
                Some(StorageBytes::inline(value(key).as_slice())),
                8196,
            );
        }
        crate::store::tests::applied_header(write, &header(8196));
    });
    let write = store.core().db.begin_write().unwrap();
    authorities.write(&write, crate::store::Recorder::Client).unwrap();
    for number in [4000, 4095, 8096, 8150, 8196] {
        let header = header(number);
        crate::block::insert(
            &mut write.open_table(BLOCKS).unwrap(),
            &mut write.open_table(crate::block::BODIES).unwrap(),
            &header.hash(),
            &header,
            Some(&(sp_storage::StateVersion::V0, &shukuzo_test_support::history::empty_body())),
            [],
            0,
        )
        .unwrap();
    }
    let _ = write.open_table(RESUME).unwrap().insert(0, (8196, header(8196).hash().0)).unwrap();
    let _ = write.open_table(crate::store::DRAINED).unwrap().insert((), (8196, 0)).unwrap();
    // reason: the store records a `:code` write's identity where it authenticates the write; every
    // seeded header has the seeded state, so its code runs from the first block.
    crate::code::history::record::<crate::code::history::CodeHash>(
        &mut write.open_table(crate::code::history::IDENTITIES).unwrap(),
        0,
        Some(crate::code::history::hash(&seeded_code())),
    )
    .unwrap();
    let merkle = shukuzo_core::merkle::MerkleValues::new(
        [CODE, b"a", b"b"]
            .map(|key| shukuzo_core::merkle::Row {
                entry: Entry::of(key).into_owned(),
                value: StorageBytes::inline(value(key)),
            })
            .to_vec(),
    )
    .unwrap();
    let mut facts = store.core().facts();
    facts.drained_merkle = merkle.clone();
    store.commit_flushed(write, facts).unwrap();
    store.replace_authorities(authorities);
    crate::store::tests::overlay(store, merkle);
    let mut published = store.core().facts();
    published.held = crate::state::held::HeldBlocks::new(
        &crate::block::Key { number: finalized.header().number, hash: finalized.hash().0 },
        None,
    );
    store.core().install(store.core().opened(published).unwrap());
}

pub(crate) fn file(store: &Store, kind: &Kind, blocks: RangeInclusive<u32>) -> File {
    recorded(store, kind, blocks, false)
}

/// The store in `path` opened again with the pruning of [`forgetting`].
pub(crate) fn reopened(path: &Path) -> Arc<Store> {
    open(path, recent(101))
}

/// A store in `path` whose next pruning pass removes the first file range's files of `a` and
/// `:code`, which their flat rows name, and keeps the window's.
pub(crate) fn forgetting(path: &Path) -> Arc<Store> {
    let store = reopened(path);
    filled(&store);
    store
}

/// Gives `store` the head, the history and the files of [`forgetting`].
fn filled(store: &Arc<Store>) {
    seed(store);
    let write = store.core().db.begin_write().unwrap();
    {
        let mut metadata = write.open_table(crate::store::METADATA).unwrap();
        let _ = metadata.insert(crate::store::HISTORY_HEAD, 4000).unwrap();
        crate::store::write_metadata(&mut metadata, crate::store::COMPLETE, Some(4000)).unwrap();
    }
    store.commit_flushed(write, store.core().facts()).unwrap();
    for key in [b"a".as_slice(), CODE] {
        let entry = Entry::Main(Entry::of(key).into_owned());
        for blocks in [4000..=4095, 8000..=8100] {
            let _ = file(store, &Kind::Storage(file::Storage::Changes(entry.clone())), blocks);
        }
        for block in [4095, 8096] {
            let _ =
                file(store, &Kind::Storage(file::Storage::Snapshot(entry.clone())), block..=block);
        }
    }
    for kind in [Kind::Chain(file::Chain::Merkle), Kind::Chain(file::Chain::Block)] {
        for blocks in [4000..=4095, 8000..=8191] {
            let _ = file(store, &kind, blocks);
        }
    }
    head(store, 8196);
}

/// A kept segment of `blocks`, as a small close records it.
fn segment(store: &Store, kind: &Kind, blocks: RangeInclusive<u32>) -> File {
    recorded(store, kind, blocks, true)
}

fn recorded(store: &Store, kind: &Kind, blocks: RangeInclusive<u32>, segment: bool) -> File {
    let from = *blocks.start();
    let snapshot = matches!(kind, Kind::Storage(file::Storage::Snapshot(_)));
    if snapshot {
        head(store, from);
    }
    let range =
        if snapshot { file::Range::Snapshot(from) } else { file::Range::Changes(blocks.clone()) };
    let numbers = if snapshot {
        vec![from]
    } else {
        [4000, 4095, 8096, 8150].into_iter().filter(|number| blocks.contains(number)).collect()
    };
    let mut rows = Vec::new();
    for number in numbers {
        match kind {
            Kind::Storage(
                file::Storage::Changes(Entry::Extrinsics)
                | file::Storage::Snapshot(Entry::Extrinsics),
            ) => {
                let empty = shukuzo_test_support::history::empty_body();
                rows.push(
                    raw::body(number, sp_storage::StateVersion::V0, &[&empty], READ_BYTES).unwrap(),
                );
            }
            Kind::Storage(file::Storage::Changes(entry) | file::Storage::Snapshot(entry)) => {
                let key = match entry {
                    Entry::Main(key) => key.bytes(),
                    Entry::Child(_) => b"a",
                    Entry::Extrinsics | Entry::Index(_) => unreachable!(),
                };
                rows.push(
                    raw::storage(key, number, Some(StorageBytes::inline(&value(key))), READ_BYTES)
                        .unwrap(),
                );
            }
            Kind::Chain(file::Chain::Merkle) => {
                for key in [CODE, b"a", b"b"] {
                    rows.push(
                        raw::storage(
                            key,
                            number,
                            Some(StorageBytes::inline(&value(key))),
                            READ_BYTES,
                        )
                        .unwrap(),
                    );
                }
            }
            Kind::Chain(file::Chain::Block) => {
                rows.push(raw::block(number, &header(number).encode(), None, READ_BYTES).unwrap());
            }
        }
    }
    rows.sort_unstable_by(|left, right| (left.key(), left.block).cmp(&(right.key(), right.block)));
    let mut output = tempfile::NamedTempFile::new().unwrap();
    let claim =
        crate::tests::write_file(output.as_file_mut(), (store, kind, &range), &rows, 64 << 20)
            .unwrap();
    fs::write(store.core().directory.join(claim.file.name()), fs::read(output.path()).unwrap())
        .unwrap();
    if let Kind::Storage(
        file::Storage::Changes(Entry::Main(_) | Entry::Child(_))
        | file::Storage::Snapshot(Entry::Main(_) | Entry::Child(_)),
    ) = kind
    {
        // reason: the range's close writes each key's newest version to its flat row, and
        // pruning forgets a removed file's range in the rows of its keys.
        let mut newest = crate::close::testing::Newest::new();
        for row in &rows {
            crate::close::testing::newer(&mut newest, row).unwrap();
        }
        crate::store::tests::stated(store, |write| {
            crate::close::testing::applied(
                &mut crate::state::flat::Tables::open(write).unwrap(),
                kind,
                from,
                store.chain().blocks_per_file(),
                &newest,
            )
            .unwrap();
        });
    }
    let write = store.core().db.begin_write().unwrap();
    let mut publication = store.core().facts();
    {
        let key = (kind.clone(), from);
        let record = file::Record {
            file: claim.file,
            range: if segment { file::Range::Segment(blocks) } else { range },
            crc: claim.footer_crc,
            writes: file::LogicalWrites::default(),
        };
        publication.insert(store.core(), &key, &record).unwrap();
        let _ = crate::store::tests::advance(&write, FILES).unwrap().insert(key, record).unwrap();
    }
    // reason: the store records a `:code` write's identity where it authenticates the write,
    // before any file holds it.
    if let Kind::Storage(file::Storage::Changes(entry) | file::Storage::Snapshot(entry)) = kind
        && *entry == Entry::Main(Entry::of(CODE).into_owned())
    {
        let mut identities = write.open_table(crate::code::history::IDENTITIES).unwrap();
        for row in &rows {
            crate::code::history::record::<crate::code::history::CodeHash>(
                &mut identities,
                row.block,
                Some(crate::code::history::hash(&seeded_code())),
            )
            .unwrap();
        }
    }
    store.commit_flushed(write, publication).unwrap();
    claim.file
}

fn one(range: RangeInclusive<u32>) -> Vec<RangeInclusive<u32>> {
    vec![range]
}

fn has(store: &Store, kind: &Kind, from: u32) -> bool {
    store
        .core()
        .db
        .begin_read()
        .unwrap()
        .open_table(FILES)
        .unwrap()
        .get((kind.clone(), from))
        .unwrap()
        .is_some()
}

#[test]
fn pruning_preserves_pins() {
    let directory = tempfile::tempdir().unwrap();
    let store = open(directory.path(), recent(101));
    seed(&store);
    let mut expected = Vec::new();
    for key in [b"a".as_slice(), CODE] {
        let kind = Kind::Storage(file::Storage::Changes(Entry::Main(Entry::of(key).into_owned())));
        for (blocks, kept) in [(4000..=4095, false), (8000..=8100, true), (8150..=8159, true)] {
            let from = *blocks.start();
            expected.push((kind.clone(), from, file(&store, &kind, blocks), kept));
        }
        let kind = Kind::Storage(file::Storage::Snapshot(Entry::Main(Entry::of(key).into_owned())));
        for (block, kept) in [(4095, key == CODE), (8096, true)] {
            expected.push((kind.clone(), block, file(&store, &kind, block..=block), kept));
        }
        if key != CODE {
            expected.push((kind.clone(), 8095, file(&store, &kind, 8095..=8095), true));
        }
    }
    for (kind, blocks) in [
        (
            Kind::Storage(file::Storage::Changes(Entry::Main(Entry::of(b"b").into_owned()))),
            8150..=8159,
        ),
        (
            Kind::Storage(file::Storage::Snapshot(Entry::Main(Entry::of(b"b").into_owned()))),
            8096..=8096,
        ),
    ] {
        let from = *blocks.start();
        expected.push((kind.clone(), from, file(&store, &kind, blocks), true));
    }
    for kind in [Kind::Chain(file::Chain::Merkle), Kind::Chain(file::Chain::Block)] {
        for (blocks, kept) in [(4000..=4095, false), (8000..=8191, true)] {
            let from = *blocks.start();
            expected.push((
                kind.clone(),
                from,
                file(&store, &kind, blocks),
                kept || matches!(kind, Kind::Chain(file::Chain::Block)),
            ));
        }
    }
    head(&store, 8196);
    let code = Kind::Storage(file::Storage::Changes(Entry::Main(Entry::of(CODE).into_owned())));
    let first = store.pin(&code, 4000).unwrap();
    let second = store.pin(&code, 4000).unwrap();
    let read = store.core().db.begin_read().unwrap();
    let before = (
        crate::state::flat::tests::facts(
            &store.core().state.begin_read().unwrap(),
            crate::state::flat::MAIN,
        )
        .0
        .len(),
        read.open_table(crate::changes::CHANGES).unwrap().len().unwrap(),
        store.core().published.load().published.drained_merkle.clone(),
    );
    let check = |remaining| {
        let _ = store.prune().unwrap();
        for (kind, from, file, kept) in &expected {
            let pinned = remaining != 0 && *kind == code && *from == 4000;
            assert_eq!(has(&store, kind, *from), *kept, "{kind:?} at {from}");
            assert_eq!(store.core().directory.join(file.name()).exists(), *kept || pinned);
        }
    };
    check(2);
    drop(first);
    check(1);
    drop(second);
    check(0);
    let read = store.core().db.begin_read().unwrap();
    assert_eq!(
        before,
        (
            crate::state::flat::tests::facts(
                &store.core().state.begin_read().unwrap(),
                crate::state::flat::MAIN,
            )
            .0
            .len(),
            read.open_table(crate::changes::CHANGES).unwrap().len().unwrap(),
            store.core().published.load().published.drained_merkle.clone(),
        )
    );
    assert_eq!(read.open_table(BLOCKS).unwrap().len().unwrap(), 3);
    assert_eq!(
        crate::state::flat::tests::fact(
            &store.core().state.begin_read().unwrap(),
            crate::state::flat::MAIN,
            CODE
        )
        .unwrap()
        .value,
        Some(StorageBytes::inline(seeded_code()))
    );
}

#[test]
fn state_leases_preserve_history_until_the_last_reader_drops() {
    let directory = tempfile::tempdir().unwrap();
    let store = open(directory.path(), recent(1));
    seed(&store);
    let kind = Kind::Storage(file::Storage::Changes(Entry::Main(Entry::of(b"a").into_owned())));
    let file = file(&store, &kind, 4000..=4095);
    let first = store.core().lease(4000);
    let second = store.core().lease(4000);
    let _ = store.prune().unwrap();
    assert!(has(&store, &kind, 4000));
    drop(first);
    let _ = store.prune().unwrap();
    assert!(has(&store, &kind, 4000));
    drop(second);
    let _ = store.prune().unwrap();
    assert!(!has(&store, &kind, 4000));
    assert!(!directory.path().join(file.name()).exists());
}

#[test]
#[expect(
    clippy::disallowed_methods,
    reason = "the test owns the reader thread whose pin pruning must keep."
)]
fn pin_blocks_pruning() {
    let directory = tempfile::tempdir().unwrap();
    let store = open(directory.path(), recent(1));
    seed(&store);
    let kind = Kind::Storage(file::Storage::Changes(Entry::Main(Entry::of(b"a").into_owned())));
    let file = file(&store, &kind, 4000..=4095);
    thread::scope(|scope| {
        let (ready, received) = mpsc::sync_channel(1);
        let (end, ended) = mpsc::sync_channel(1);
        let reader_store = &store;
        let reader_kind = &kind;
        let reader = scope.spawn(move || {
            let pin = reader_store.pin(reader_kind, 4000).unwrap();
            ready.send(()).unwrap();
            ended.recv().unwrap();
            assert_eq!(File::import(&mut pin.reader().unwrap()).unwrap(), file);
        });
        received.recv().unwrap();
        let _ = store.prune().unwrap();
        assert!(!has(&store, &kind, 4000));
        assert!(directory.path().join(file.name()).exists());
        end.send(()).unwrap();
        reader.join().unwrap();
    });
    let _ = store.prune().unwrap();
    assert!(!directory.path().join(file.name()).exists());
    assert!(
        matches!(store.pin(&kind, 4000), Err(ref error @ StoreError::MissingHistory { block: 4000 }) if error.kind() == ErrorKind::Unavailable)
    );
}

#[test]
fn pruning_recovers_after_reference_commit() {
    let directory = tempfile::tempdir().unwrap();
    let store = open(directory.path(), recent(1));
    seed(&store);
    let file = file(&store, &Kind::Chain(file::Chain::Merkle), 4000..=4095);
    let write = store.core().db.begin_write().unwrap();
    let current = store.core().published.load_full();
    let mut publication = current.published.clone();
    for (key, _) in current.published.catalogue.iter() {
        publication.remove(key);
    }
    crate::store::tests::advance(&write, FILES).unwrap().retain(|_, _| false).unwrap();
    store.commit_flushed(write, publication).unwrap();
    drop((current, store));
    assert!(directory.path().join(file.name()).exists());
    let store = open(directory.path(), recent(1));
    assert!(!directory.path().join(file.name()).exists());
    assert_eq!(store.core().db.begin_read().unwrap().open_table(BLOCKS).unwrap().len().unwrap(), 5);
}

/// Open unlinks a file nothing references and then syncs its directory once; an open that unlinks
/// nothing syncs no directory.
#[test]
fn startup_unlinks_unreferenced_file() {
    let directory = tempfile::tempdir().unwrap();
    let store = open(directory.path(), None);
    seed(&store);
    let kept = file(&store, &Kind::Chain(file::Chain::Block), 4000..=4095);
    let orphan = File::import(&mut b"orphan".as_slice()).unwrap();
    fs::write(directory.path().join(orphan.name()), b"orphan").unwrap();
    let unknown = directory.path().join("operator notes");
    fs::write(&unknown, b"keep").unwrap();
    let upper = directory.path().join("A".repeat(64));
    fs::write(&upper, b"keep").unwrap();
    let subdirectory = directory.path().join("b".repeat(64));
    fs::create_dir(&subdirectory).unwrap();
    std::os::unix::fs::symlink(&unknown, directory.path().join("c".repeat(64))).unwrap();
    drop(store);
    let store = open(directory.path(), None);
    assert!(!directory.path().join(orphan.name()).exists());
    assert_eq!(store.core().writes.directory_syncs.get(), 1);
    assert!(directory.path().join(kept.name()).exists());
    assert!(has(&store, &Kind::Chain(file::Chain::Block), 4000));
    assert_eq!(fs::read(unknown).unwrap(), b"keep");
    assert!(upper.exists());
    assert!(subdirectory.is_dir());
    assert!(directory.path().join("c".repeat(64)).is_symlink());
    let _ = store.prune().unwrap();
    assert!(directory.path().join(kept.name()).exists());
    let bytes = fs::read(directory.path().join(kept.name())).unwrap();
    drop(store);
    fs::remove_file(directory.path().join(kept.name())).unwrap();
    assert!(
        matches!(Store::admit_directory(directory.path(), 64 << 20), Err(StoreError::MissingFile { file }) if file == kept)
    );
    fs::write(directory.path().join(kept.name()), &bytes).unwrap();
    let store = open(directory.path(), None);
    assert_eq!(store.core().writes.directory_syncs.get(), 0);
    assert!(has(&store, &Kind::Chain(file::Chain::Block), 4000));
    fs::remove_file(directory.path().join(kept.name())).unwrap();
    assert!(
        matches!(store.pin(&Kind::Chain(file::Chain::Block), 4000), Err(ref error @ StoreError::MissingFile { file }) if error.kind() == ErrorKind::Damaged && file == kept)
    );
    fs::write(directory.path().join(kept.name()), bytes).unwrap();
    let pin = store.pin(&Kind::Chain(file::Chain::Block), 4000).unwrap();
    assert_eq!(File::import(&mut pin.reader().unwrap()).unwrap(), kept);
}

#[test]
fn pruning_refuses_an_unreadable_file() {
    for damage in ["truncated", "checksum", "missing"] {
        let directory = tempfile::tempdir().unwrap();
        let store = open(directory.path(), recent(1));
        seed(&store);
        let _ = file(&store, &Kind::Chain(file::Chain::Block), 4000..=4000);
        let write = store.core().db.begin_write().unwrap();
        crate::store::write_metadata(
            &mut write.open_table(crate::store::METADATA).unwrap(),
            crate::store::JUSTIFIED,
            Some(0),
        )
        .unwrap();
        store.commit_flushed(write, store.core().facts()).unwrap();
        let kind = Kind::Storage(file::Storage::Changes(Entry::Main(Entry::of(b"a").into_owned())));
        let file = file(&store, &kind, 4000..=4095);
        let path = directory.path().join(file.name());
        let mut bytes = fs::read(&path).unwrap();
        match damage {
            "truncated" => fs::write(&path, b"damaged").unwrap(),
            "checksum" => {
                *bytes.last_mut().unwrap() ^= 1;
                fs::write(&path, &bytes).unwrap();
            }
            "missing" => fs::remove_file(&path).unwrap(),
            _ => unreachable!(),
        }
        let published = store.core().published.load_full();
        let database = fs::read(directory.path().join("store.redb")).unwrap();
        let (sender, receiver) = mpsc::sync_channel(1);
        let received = thread::scope(|scope| {
            let reading = store.core().files.read();
            let _ = scope.spawn(|| sender.send(store.prune()).unwrap());
            let received = receiver.recv_timeout(Duration::from_secs(30));
            drop(reading);
            received
        });
        let Ok(result) = received else {
            panic!("{damage}: pruning must refuse while a reader holds the files");
        };
        assert!(
            matches!(
                result,
                Err(ref error)
                    if error.kind() == ErrorKind::Damaged
                        && matches!(
                            error,
                            StoreError::FileLengthMismatch { file: found }
                                | StoreError::MalformedFile { file: found }
                                | StoreError::MissingFile { file: found }
                                if *found == file
                        )
            ),
            "{damage}: pruning must refuse and name the unreadable file, got {result:?}"
        );
        assert!(Arc::ptr_eq(&published, &store.core().published.load_full()));
        assert_eq!(fs::read(directory.path().join("store.redb")).unwrap(), database);
        assert!(has(&store, &kind, 4000));
        assert_eq!(path.exists(), damage != "missing");
    }
}

#[test]
fn pruning_deletes_history_by_range() {
    let directory = tempfile::tempdir().unwrap();
    let store = open(directory.path(), recent(100));
    seed(&store);
    let entries = [vec![4], vec![4, 5], vec![6], vec![7]].map(|key| Entry::Child(key.into()));
    let mut removed = Vec::new();
    let mut kept = Vec::new();
    for (at, entry) in entries.iter().enumerate() {
        let kind = Kind::Storage(file::Storage::Changes(entry.clone()));
        if at == 0 || at == 2 {
            removed.push((kind.clone(), file(&store, &kind, 4000..=4095)));
        }
        if at != 2 {
            kept.push((kind.clone(), file(&store, &kind, 4096..=8191)));
        }
    }
    let rows = || {
        let read = store.core().state.begin_read().unwrap();
        entries.each_ref().map(|entry| {
            let Entry::Child(child) = entry else { unreachable!("child entries") };
            let child = [DEFAULT_CHILD_STORAGE_KEY_PREFIX, child.as_ref()].concat();
            let fact = crate::state::flat::tests::fact(
                &read,
                crate::state::flat::CHILDREN,
                (child.as_slice(), b"a".as_slice()),
            )
            .unwrap();
            (fact.value.is_some(), fact.block, fact.runs)
        })
    };
    assert_eq!(
        rows(),
        [
            (true, 8150, one(0..=1)),
            (true, 8150, one(1..=1)),
            (true, 4095, one(0..=0)),
            (true, 8150, one(1..=1)),
        ]
    );
    let _ = store.prune().unwrap();
    for (kind, file) in removed {
        assert!(!has(&store, &kind, 4000));
        assert!(!directory.path().join(file.name()).exists());
    }
    for (kind, file) in kept {
        assert!(has(&store, &kind, 4096));
        assert!(directory.path().join(file.name()).exists());
    }
    // A pruned range leaves the rows of its keys; a key still holding a value keeps its row.
    assert_eq!(
        rows(),
        [
            (true, 8150, one(1..=1)),
            (true, 8150, one(1..=1)),
            (true, 4095, Vec::new()),
            (true, 8150, one(1..=1)),
        ]
    );
}

/// Sources recorded out of block order: pruning forgets a removed file's range in the flat rows
/// of its keys in the transaction that drops the file, so a reader holding the earlier
/// publication keeps the pruned files and their ranges, the files are unlinked only after that
/// reader drops, and a reopen keeps every derived row.
#[test]
fn pruning_forgets_ranges_before_unlinking() {
    let directory = tempfile::tempdir().unwrap();
    let store = open(directory.path(), recent(100));
    seed(&store);
    let child = |name: &[u8]| Kind::Storage(file::Storage::Changes(Entry::Child(name.into())));
    let code = Kind::Storage(file::Storage::Changes(Entry::Main(Entry::of(CODE).into_owned())));
    let recorded = [
        (child(b"first"), 4096..=8191),
        (child(b"second"), 4000..=4095),
        (code.clone(), 4096..=8191),
        (child(b"first"), 4000..=4095),
        (code, 4000..=4095),
        (child(b"third"), 4096..=8191),
    ]
    .map(|(kind, blocks)| (*blocks.start() == 4096, file(&store, &kind, blocks)));
    head(&store, 8196);
    let ranges = |published: &crate::store::Committed| {
        let view = &published.published.view;
        let code =
            view.head().unwrap().get(CODE).unwrap().unwrap().value().history.runs().collect();
        let children = [b"first".as_slice(), b"second", b"third"].map(|name| {
            let child = [DEFAULT_CHILD_STORAGE_KEY_PREFIX, name].concat();
            let found = crate::state::flat::find::<crate::state::flat::Found, _>(
                view.child_head().unwrap(),
                view.child_values().unwrap(),
                view.child_graves().unwrap(),
                &(child.as_slice(), b"a".as_slice()),
            )
            .unwrap()
            .unwrap();
            found.history().runs().collect::<Vec<_>>()
        });
        (code, children)
    };
    let held = store.core().published.load_full();
    let before = (one(0..=1), [one(0..=1), one(0..=0), one(1..=1)]);
    assert_eq!(ranges(&held), before);
    let _ = store.prune().unwrap();
    let pruned = store.core().published.load_full();
    assert_eq!(ranges(&held), before, "the holding reader keeps its ranges");
    assert_eq!(ranges(&pruned), (one(1..=1), [one(1..=1), Vec::new(), one(1..=1)]));
    for (_, file) in &recorded {
        assert!(directory.path().join(file.name()).exists(), "the holding reader keeps {file:?}");
    }
    drop((pruned, held));
    crate::prune::retired(&store, &store.core().files.write()).unwrap();
    for (kept, file) in &recorded {
        assert_eq!(directory.path().join(file.name()).exists(), *kept);
    }
    let derived = crate::store::tests::derived(&store);
    drop(store);
    let store = open(directory.path(), recent(100));
    assert_eq!(crate::store::tests::derived(&store), derived);
}

/// Two files of one range hold a key whose row is a deletion: pruning both forgets the range once
/// the second leaves the catalogue, which drops the row, and refuses nothing.
#[test]
fn pruning_two_files_of_a_range_drops_a_deleted_row_once() {
    let directory = tempfile::tempdir().unwrap();
    let store = open(directory.path(), recent(100));
    seed(&store);
    let kind = Kind::Storage(file::Storage::Changes(Entry::Child(b"gone".as_slice().into())));
    let _ = file(&store, &kind, 4000..=4047);
    let _ = file(&store, &kind, 4048..=4095);
    let key = [DEFAULT_CHILD_STORAGE_KEY_PREFIX, b"gone"].concat();
    let _ = crate::store::tests::stated(&store, |write| {
        crate::state::flat::write(
            &mut crate::state::flat::Trie::open(write, &crate::state::flat::CHILDREN).unwrap(),
            &(key.as_slice(), b"a".as_slice()),
            None,
            4095,
            0,
        )
        .unwrap()
    });
    head(&store, 8196);
    let _ = store.prune().unwrap();
    let published = store.core().published.load_full();
    assert!(!has(&store, &kind, 4000) && !has(&store, &kind, 4048));
    assert!(
        published
            .published
            .view
            .child_graves()
            .unwrap()
            .get((key.as_slice(), b"a".as_slice()))
            .unwrap()
            .is_none()
    );
}

#[test]
fn pruning_requires_a_finalized_head() {
    let directory = tempfile::tempdir().unwrap();
    let store = open(directory.path(), recent(1));
    assert!(matches!(
        store.prune(),
        Err(ref error) if same(error, &StoreError::MissingHead)
    ));
}

#[test]
fn pruning_includes_window_endpoints() {
    let directory = tempfile::tempdir().unwrap();
    let store = open(directory.path(), recent(1));
    seed(&store);
    let kind = Kind::Storage(file::Storage::Snapshot(Entry::Main(Entry::of(b"a").into_owned())));
    let genesis = file(&store, &kind, 0..=0);
    let _ = store.prune().unwrap();
    assert!(has(&store, &kind, 0));
    assert!(directory.path().join(genesis.name()).exists());
    let _ = file(&store, &kind, 1..=1);
    head(&store, 1);
    let _ = store.prune().unwrap();
    assert_eq!(store.core().facts().first_kept, 1);
    assert!(has(&store, &kind, 0));
    assert!(directory.path().join(genesis.name()).exists());
    let _ = file(&store, &kind, 2..=2);
    head(&store, 2);
    let _ = store.prune().unwrap();
    assert!(!has(&store, &kind, 0));
    assert!(!directory.path().join(genesis.name()).exists());
    let last = file(&store, &kind, u32::MAX..=u32::MAX);
    let _ = store.prune().unwrap();
    assert!(has(&store, &kind, u32::MAX));
    assert!(directory.path().join(last.name()).exists());
    drop(store);

    let directory = tempfile::tempdir().unwrap();
    let store = open(directory.path(), recent(u32::MAX));
    seed(&store);
    let _ = file(&store, &kind, 0..=0);
    head(&store, 300);
    let _ = store.prune().unwrap();
    assert!(has(&store, &kind, 0));
}

#[test]
fn a_replay_snapshot_advances_the_public_floor_only_once() {
    let directory = tempfile::tempdir().unwrap();
    let store = open(directory.path(), recent(1));
    seed(&store);
    let kind = snapshot_at_4000(&store);
    let _ = store.prune().unwrap();
    assert_eq!(store.core().facts().first_kept, 4001);
    assert!(has(&store, &kind, 4000));
    head(&store, 4002);
    let _ = store.prune().unwrap();
    assert_eq!(store.core().facts().first_kept, 4001);
    assert_eq!(store.core().published.load().holding(4001).state(), Some(4000));
}

fn snapshot_at_4000(store: &Store) -> Kind {
    let write = store.core().db.begin_write().unwrap();
    let mut metadata = write.open_table(crate::store::METADATA).unwrap();
    let _ = metadata.insert(crate::store::HISTORY_HEAD, 4000).unwrap();
    crate::store::write_metadata(&mut metadata, crate::store::COMPLETE, Some(4000)).unwrap();
    drop(metadata);
    for number in [4001, 4002] {
        let header = header(number);
        crate::block::insert(
            &mut write.open_table(BLOCKS).unwrap(),
            &mut write.open_table(crate::block::BODIES).unwrap(),
            &header.hash(),
            &header,
            Some(&(sp_storage::StateVersion::V0, &shukuzo_test_support::history::empty_body())),
            [],
            0,
        )
        .unwrap();
        let _ = write
            .open_table(crate::store::KEY_LOOKUP)
            .unwrap()
            .insert(header.hash().0, number)
            .unwrap();
    }
    store.commit_flushed(write, store.core().facts()).unwrap();
    let kind = Kind::Storage(file::Storage::Snapshot(Entry::Main(Entry::of(b"a").into_owned())));
    let _ = file(store, &kind, 4000..=4000);
    let _ = file(store, &kind, 4001..=4001);
    head(store, 4001);
    kind
}

#[test]
fn a_prune_resume_does_not_retire_the_same_range_at_the_next_head() {
    let source = shukuzo_test_utils::directory::scratch();
    let store = open(source.path(), recent(1));
    seed(&store);
    let snapshot = snapshot_at_4000(&store);
    let changes = changes_of_a();
    let changes_file = file(&store, &changes, 3999..=4000);
    // reason: the fixture's unchanged root has been applied at this head, so the
    // recovered store can open without any finalized journal to replay.
    crate::store::tests::stated(&store, |write| {
        crate::store::tests::applied_header(write, &header(4001))
    });
    let write = store.core().db.begin_write().unwrap();
    let _ = write.open_table(crate::store::DRAINED).unwrap().insert((), (4001, 0)).unwrap();
    let mut published = store.core().facts();
    published.held = crate::state::held::tests::over(4001);
    store.commit_flushed(write, published).unwrap();
    let restored = shukuzo_test_utils::directory::scratch();
    let mut power = crate::store::tests::PowerLoss::new(source.path());
    let capture = power.before_forgetting(restored.path());
    assert_eq!(store.prune().unwrap(), Some(4001));
    drop(capture);

    let recovered = open(restored.path(), recent(1));
    assert_eq!(recovered.core().facts().first_kept, 4001);
    assert_eq!(recovered.pin(&changes, 3999).unwrap().file(), changes_file);
    let refused = matches!(
        recovered.changes(&changes, 3999),
        Err(StoreError::MissingHistory { block: 3999 })
    );
    for image in [&store, &recovered] {
        head(image, 4002);
        assert_eq!(image.prune().unwrap(), Some(4002));
        assert_eq!(image.core().facts().first_kept, 4001);
        assert_eq!(image.core().published.load().holding(4001).state(), Some(4000));
        assert_eq!(image.core().published.load().holding(4000).component(), Some(4000));
        assert_eq!(image.value(&header(4001).hash(), b"a").unwrap(), Some(b"value".to_vec()));
        assert!(has(image, &snapshot, 4000));
        assert!(!has(image, &changes, 3999));
    }
    assert!(refused);
    assert_eq!(retirements(&recovered), retirements(&store));
}

pub(crate) fn retirements(store: &Store) -> BTreeMap<(Kind, u32), [u8; crate::block::HASH_LEN]> {
    let published = store.core().published.load();
    published
        .read
        .open_table(crate::store::REPLAY_FILES)
        .unwrap()
        .iter()
        .unwrap()
        .map(|row| {
            let (key, hash) = row.unwrap();
            (key.value(), hash.value())
        })
        .collect()
}

#[test]
fn a_replay_snapshot_is_private_to_state_reads() {
    let directory = tempfile::tempdir().unwrap();
    let store = open(directory.path(), recent(1));
    seed(&store);
    let kind = Kind::Storage(file::Storage::Snapshot(Entry::Main(Entry::of(b"a").into_owned())));
    let old = file(&store, &kind, 0..=0);
    assert_eq!(store.changes(&kind, 0).unwrap().range(), 0..=0);
    let _ = file(&store, &kind, 1..=1);
    head(&store, 1);
    let _ = store.prune().unwrap();
    assert!(has(&store, &kind, 0));
    assert_eq!(retirements(&store).get(&(kind.clone(), 0)), Some(&old.hash().0));
    assert!(matches!(store.changes(&kind, 0), Err(StoreError::MissingHistory { block: 0 })));

    let directory = tempfile::tempdir().unwrap();
    let store = forgetting(directory.path());
    assert_eq!(store.prune().unwrap(), Some(8096));
    assert_eq!(store.changes(&changes_of_a(), 8000).unwrap().range(), 8000..=8100);
}

#[test]
fn pruning_keeps_only_the_required_merkle_predecessor() {
    for (window, number, older, parent, current) in [
        (1, 8150, 4000..=4095, 8096..=8149, 8150..=8150),
        (100, 8196, 4000..=4094, 4095..=4095, 4096..=8191),
    ] {
        let directory = tempfile::tempdir().unwrap();
        let store = open(directory.path(), recent(window));
        seed(&store);
        let kind = Kind::Chain(file::Chain::Merkle);
        let files =
            [(older, false), (parent, window == 1), (current, true)].map(|(range, kept)| {
                let from = *range.start();
                (from, file(&store, &kind, range), kept)
            });
        head(&store, number);
        let _ = store.prune().unwrap();
        for (from, file, kept) in files {
            assert_eq!(has(&store, &kind, from), kept, "Merkle file at {from}");
            assert_eq!(
                directory.path().join(file.name()).exists(),
                kept,
                "physical Merkle file at {from}"
            );
        }
    }
}

#[test]
fn pruning_drops_merkle_ranges_between_prerequisites() {
    for floor in [4000, 4095] {
        let directory = tempfile::tempdir().unwrap();
        let store = open(directory.path(), recent(100));
        seed(&store);
        let _ = file(
            &store,
            &Kind::Storage(file::Storage::Snapshot(Entry::Main(Entry::of(b"a").into_owned()))),
            floor..=floor,
        );
        let kind = Kind::Chain(file::Chain::Merkle);
        let files = [
            (3999..=3999, false),
            (4000..=4095, true),
            (4096..=7998, false),
            (7999..=7999, false),
            (8000..=8191, true),
        ]
        .map(|(range, kept)| {
            let from = *range.start();
            (from, file(&store, &kind, range), kept)
        });
        head(&store, 8196);
        let _ = store.prune().unwrap();
        for (from, file, kept) in files {
            assert_eq!(has(&store, &kind, from), kept, "Merkle file at {from}");
            assert_eq!(directory.path().join(file.name()).exists(), kept);
        }
    }
}

#[test]
fn availability_follows_pruning() {
    let directory = tempfile::tempdir().unwrap();
    let store = open(directory.path(), recent(1));
    seed(&store);
    let entry = Entry::Main(Entry::of(b"a").into_owned());
    let kind = Kind::Storage(file::Storage::Snapshot(entry.clone()));
    let _ = file(&store, &kind, 0..=0);
    assert!(store.availability(0..=0).unwrap().as_slice()[0].available.contains(&entry));
    head(&store, 1);
    let _ = store.prune().unwrap();
    assert!(has(&store, &kind, 0));
    assert!(!store.availability(0..=0).unwrap().as_slice()[0].available.contains(&entry));
    let _ = file(&store, &kind, 1..=1);
    head(&store, 2);
    let _ = store.prune().unwrap();
    assert!(!has(&store, &kind, 0));
    assert!(
        !store.availability(0..=0).unwrap().as_slice()[0].available.contains(&entry),
        "pruning starts a files generation"
    );
}

/// The window's first block, which is also the history start backfill stops at, saturates at
/// genesis and holds at the maximum height, where `head + 1` would overflow.
#[test]
fn window_start_holds_at_the_maximum_height() {
    use crate::prune::kept_from;
    assert_eq!(kept_from(u32::MAX, None, 0), 0);
    assert_eq!(kept_from(u32::MAX, recent(1), 0), u32::MAX);
    assert_eq!(kept_from(u32::MAX, recent(256), 0), u32::MAX - 255);
    assert_eq!(kept_from(u32::MAX, recent(u32::MAX), 0), 1);
    assert_eq!(kept_from(10, recent(256), 0), 0);
    assert_eq!(kept_from(255, recent(256), 0), 0);
    assert_eq!(kept_from(256, recent(256), 0), 1);
    assert_eq!(kept_from(256, recent(256), 100), 100);
    assert_eq!(kept_from(256, recent(16), 100), 241);
}

#[test]
fn pruning_keeps_distinct_snapshot_floors_and_overlapping_changes() {
    let directory = tempfile::tempdir().unwrap();
    let store = open(directory.path(), recent(7));
    seed(&store);
    let main = Entry::Main(Entry::of(b"a").into_owned());
    let child = Entry::Child(b"child".to_vec().into());
    let mut expected = Vec::new();
    for (entry, snapshots, changes) in [
        (
            main,
            [(8096, false), (8150, true)],
            [(4096..=8096, false), (8097..=8190, true), (8098..=8191, true)],
        ),
        (
            child,
            [(4095, false), (8096, true)],
            [(4096..=8096, false), (8097..=8150, true), (8090..=8190, true)],
        ),
    ] {
        let kind = Kind::Storage(file::Storage::Snapshot(entry.clone()));
        for (number, kept) in snapshots {
            let _ = file(&store, &kind, number..=number);
            expected.push((kind.clone(), number, kept));
        }
        let kind = Kind::Storage(file::Storage::Changes(entry));
        for (range, kept) in changes {
            let from = *range.start();
            let _ = file(&store, &kind, range);
            expected.push((kind.clone(), from, kept));
        }
    }
    let kind = Kind::Chain(file::Chain::Merkle);
    for (range, kept) in [(1..=4000, false), (4096..=8096, true), (8097..=8150, true)] {
        let from = *range.start();
        let _ = file(&store, &kind, range);
        expected.push((kind.clone(), from, kept));
    }
    head(&store, 8196);
    let _ = store.prune().unwrap();
    for (kind, from, kept) in expected {
        assert_eq!(has(&store, &kind, from), kept, "{kind:?} at {from}");
    }
}

#[test]
fn pruning_selection_does_not_visit_kept_tails_or_archive_files() {
    let directory = tempfile::tempdir().unwrap();
    let kind = Kind::Storage(file::Storage::Snapshot(Entry::Main(Entry::of(b"a").into_owned())));
    let mut visits = Vec::new();
    for (name, last) in [("short", 8097), ("long", 8160)] {
        let store = open(&directory.path().join(name), recent(101));
        seed(&store);
        for number in [0, 4095].into_iter().chain(8096..=last) {
            let _ = file(&store, &kind, number..=number);
        }
        head(&store, 8197);
        crate::probe::tests::clear(crate::probe::Site::PruneCandidate);
        let _ = store.prune().unwrap();
        visits.push(crate::probe::tests::counted(crate::probe::Site::PruneCandidate));
        assert!(!has(&store, &kind, 0));
        assert!(!has(&store, &kind, 4095));
        for number in 8096..=last {
            assert!(has(&store, &kind, number));
        }
    }
    assert_eq!(visits, [3, 3]);

    let store = open(&directory.path().join("archive"), None);
    seed(&store);
    for number in [0, 4095, 8096, 8160] {
        let _ = file(&store, &kind, number..=number);
    }
    head(&store, 8196);
    crate::probe::tests::clear(crate::probe::Site::PruneCandidate);
    let _ = store.prune().unwrap();
    assert_eq!(crate::probe::tests::counted(crate::probe::Site::PruneCandidate), 0);
    for number in [0, 4095, 8096, 8160] {
        assert!(has(&store, &kind, number));
    }
}

/// An unchanged entry's bootstrap floor does not extend the blocks needing runtime code.
#[test]
fn code_pruning_uses_the_kept_blocks_and_their_parent() {
    let directory = tempfile::tempdir().unwrap();
    let store = open(directory.path(), recent(3));
    seed(&store);
    let code = Kind::Storage(file::Storage::Snapshot(Entry::Main(Entry::of(CODE).into_owned())));
    for at in [4000, 8096, 8193] {
        let _ = file(&store, &code, at..=at);
    }
    let unchanged =
        Kind::Storage(file::Storage::Snapshot(Entry::Main(Entry::of(b"a").into_owned())));
    let _ = file(&store, &unchanged, 4000..=4000);
    head(&store, 8196);
    let _ = store.prune().unwrap();
    assert!(has(&store, &unchanged, 4000));
    assert!(has(&store, &code, 8193));
    assert!(!has(&store, &code, 4000));
    let published = store.core().published.load_full();
    let raw = published.file_catalogue(crate::store::FileAccess::Physical);
    let public = published.file_catalogue(crate::store::FileAccess::Public);
    // The preceding declaration needs the last code anchor before the execution parent.
    let key = (code, 8096);
    let anchor = raw.row(&key).unwrap();
    assert!(!public.permits(&key, anchor));
}

/// A catalogue change retries selection; repeated changes cannot own closing indefinitely, and
/// a refused selection prunes nothing until pruning runs again.
#[test]
fn pruning_bounds_catalogue_revision_retries() {
    for changes in [1, 2] {
        let directory = tempfile::tempdir().unwrap();
        let store = open(directory.path(), recent(3));
        seed(&store);
        let kind = Kind::Chain(file::Chain::Merkle);
        let _ = file(&store, &kind, 4000..=4095);
        crate::probe::tests::clear(crate::probe::Site::PruneSelection);
        let left = change_revisions();
        *left.lock() = changes;
        let result = store.prune();
        assert_eq!(*left.lock(), 0);
        assert_eq!(crate::probe::tests::counted(crate::probe::Site::PruneSelection), 2);
        if changes == 1 {
            assert!(matches!(result, Ok(Some(_))), "{result:?}");
            assert!(!has(&store, &kind, 4000));
        } else {
            assert!(
                matches!(result, Ok(None)),
                "two stale selections release closing unpruned, got {result:?}"
            );
            assert!(has(&store, &kind, 4000));
            assert!(matches!(store.prune(), Ok(Some(_))));
            assert!(!has(&store, &kind, 4000));
        }
    }
}

/// An empty retirement queue has no file identities to resolve in the database.
#[test]
fn empty_retirement_queue_needs_no_catalogue_transaction() {
    let directory = tempfile::tempdir().unwrap();
    let store = open(directory.path(), None);
    assert_eq!(store.core().retired.lock().as_slice(), []);
    let transaction = store.core().db.begin_write().unwrap();
    let _ = transaction.delete_table(FILES).unwrap();
    transaction.commit().unwrap();
    crate::prune::retired(&store, &store.core().files.write()).unwrap();
}

/// An unlink of no files has no references to read.
#[test]
fn an_empty_unlink_reads_no_catalogue() {
    let directory = tempfile::tempdir().unwrap();
    let store = open(directory.path(), None);
    let transaction = store.core().db.begin_write().unwrap();
    let _ = transaction.delete_table(FILES).unwrap();
    transaction.commit().unwrap();
    crate::prune::unlink(&store, []).unwrap();
}

/// Every flat row's key and row.
fn rows(store: &Store) -> Vec<String> {
    let read = store.core().state.begin_read().unwrap();
    let (main, _) = crate::state::flat::tests::facts(&read, crate::state::flat::MAIN);
    let (children, _) = crate::state::flat::tests::facts(&read, crate::state::flat::CHILDREN);
    main.iter().chain(&children).map(|(key, fact)| format!("{key:?} {fact:?}")).collect()
}

/// Block-window pruning leaves the segments below the window to their range merge, which reads
/// every Merkle segment of its range.
#[test]
fn block_window_pruning_leaves_segments_to_their_range_merge() {
    let directory = tempfile::tempdir().unwrap();
    let store = open(directory.path(), recent(10));
    seed(&store);
    let changes = Kind::Storage(file::Storage::Changes(Entry::Main(Entry::of(b"a").into_owned())));
    let merkle = Kind::Chain(file::Chain::Merkle);
    let files = [8096..=8127, 8128..=8159]
        .map(|blocks| [&changes, &merkle].map(|kind| segment(&store, kind, blocks.clone())));
    let held = rows(&store);
    let _ = store.prune().unwrap();
    for (from, files) in [8096, 8128].into_iter().zip(files) {
        for (kind, file) in [&changes, &merkle].into_iter().zip(files) {
            assert!(has(&store, kind, from), "{kind:?} at {from}");
            assert!(directory.path().join(file.name()).exists(), "{kind:?} at {from}");
        }
    }
    assert_eq!(rows(&store), held);
}

/// A row's key and payload.
type Read = (Vec<u8>, Vec<u8>);

/// The rows `cursor` reads to its end.
fn cursor_rows(mut cursor: crate::import::cursor::Rows) -> Result<Vec<Read>, StoreError> {
    let mut rows = Vec::new();
    while let Some(page) =
        cursor.read_with(&mut shukuzo_core::memory::Charge::default(), &|_| Ok(()), None)?
    {
        rows.extend(page.iter().map(|row| (row.key().to_vec(), row.payload().to_vec())));
    }
    Ok(rows)
}

/// `store`'s pruning, its first pass paused between its selection and its removal while
/// `during` runs.
#[expect(
    clippy::disallowed_methods,
    reason = "the test owns the pruning thread that waits between selection and commit"
)]
pub(crate) fn paused<T>(store: &Arc<Store>, during: impl FnOnce() -> T) -> (Option<u32>, T) {
    let (entered, entering) = mpsc::sync_channel(1);
    let (proceed, proceeding) = mpsc::sync_channel(1);
    let pruning = Arc::clone(store);
    let pruner = thread::spawn(move || {
        hold_publication(entered, proceeding);
        pruning.prune()
    });
    entering.recv().unwrap();
    let during = during();
    proceed.send(()).unwrap();
    (pruner.join().unwrap().unwrap(), during)
}

fn changes_of_a() -> Kind {
    Kind::Storage(file::Storage::Changes(Entry::Main(Entry::of(b"a").into_owned())))
}

/// A cursor over `blocks` of the changes of `a`, leased at its first block.
fn cursor(store: &Store, blocks: RangeInclusive<u32>) -> crate::import::cursor::Rows {
    crate::import::cursor::Rows::new(
        Arc::clone(store.core()),
        &store.chain().genesis_hash(),
        changes_of_a(),
        blocks.clone(),
        crate::store::Hold::Work(store.core().lease(*blocks.start())),
    )
    .unwrap()
}

/// A client's hold serving `block`.
fn client(store: &Store, block: u32) -> crate::store::Hold {
    crate::store::Hold::Read(store.core().lease(block))
}

/// Installs the publication a removal that kept every file from `block` installs, while a
/// client's lease would still hold a real pass off.
fn removed_below(store: &Store, block: u32) {
    let write = store.core().db.begin_write().unwrap();
    let _ = write
        .open_table(crate::store::METADATA)
        .unwrap()
        .insert(crate::store::FIRST_KEPT, block)
        .unwrap();
    write.commit().unwrap();
    let published = store.core().facts();
    store.core().install(store.core().opened(published).unwrap());
}

/// Installs `store`'s publication with its committed and finalized heads at `number`, which
/// moves its window.
fn finalized_at(store: &Store, number: u32) {
    let mut published = store.core().facts();
    let hash = published.committed.expect("the store has a committed head").hash();
    published.committed = Some(crate::store::CommittedHead::new(number, &hash));
    published.authorities = Arc::new(finalized_through(store, number));
    store.core().install(store.core().opened(published).unwrap());
}

/// Asserts that `error` refuses `block` as history the store does not keep.
fn refused_before_first_kept<E>(error: E, block: u32)
where
    StoreError: From<E>,
{
    let error = StoreError::from(error);
    assert_eq!(error.kind(), ErrorKind::Unavailable);
    assert!(
        matches!(error, StoreError::MissingHistory { block: refused } if refused == block),
        "{error:?}"
    );
}

/// A client's cursor whose blocks a removal passes between two of its calls refuses the next
/// call, rather than ending with no rows.
#[test]
fn a_client_cursor_the_window_passed_between_calls_refuses() {
    let directory = tempfile::tempdir().unwrap();
    let store = forgetting(directory.path());
    let mut rows = crate::import::cursor::Rows::new(
        Arc::clone(store.core()),
        &store.chain().genesis_hash(),
        changes_of_a(),
        4000..=4095,
        client(&store, 4000),
    )
    .unwrap();
    let mut read =
        || rows.read_with(&mut shukuzo_core::memory::Charge::default(), &|_| Ok(()), None);
    assert!(read().unwrap().is_some(), "the publication holds its rows");
    removed_below(&store, 8096);
    refused_before_first_kept(read().unwrap_err(), 4000);
    refused_before_first_kept(read().unwrap_err(), 4000);
}

/// A client's reverse cursor still needs its range's first block, so it refuses once a pass
/// removed that block's files, even while the blocks it reads next are kept.
#[test]
fn a_client_reverse_cursor_refuses_once_the_window_passes_its_first_block() {
    let directory = tempfile::tempdir().unwrap();
    let store = forgetting(directory.path());
    assert_eq!(store.prune().unwrap(), Some(8096));
    let mut rows = crate::import::cursor::Rows::new(
        Arc::clone(store.core()),
        &store.chain().genesis_hash(),
        changes_of_a(),
        4000..=8100,
        client(&store, 4000),
    )
    .unwrap();
    rows.select_reverse(crate::import::Direction::Reverse).unwrap();
    refused_before_first_kept(
        rows.read_with(&mut shukuzo_core::memory::Charge::default(), &|_| Ok(()), None)
            .unwrap_err(),
        4000,
    );
}

/// A client's point read of a block a pass removed refuses; a pass the node's own work holds
/// at that block removes nothing, and the block stays served to a client.
#[test]
fn a_client_point_read_below_the_window_refuses() {
    let directory = tempfile::tempdir().unwrap();
    let store = forgetting(directory.path());
    let point = |hold| {
        crate::import::history::point::Rows::<file::Row>::new(
            Arc::clone(store.core()),
            &store.chain().genesis_hash(),
            crate::import::history::point::Request {
                entry: Entry::Main(Entry::of(b"a").into_owned()),
                block: 4095,
                prefix: b"a".to_vec(),
                limit: crate::import::history::point::Limit { rows: 8, bytes: 1 << 20 },
                absent: crate::import::history::point::Absent::Captured(None),
                provenance: crate::import::history::point::Provenance::Applied,
                admit: shukuzo_core::memory::Charge::default(),
            },
            hold,
            Arc::new(crate::state::kept::Publication::current(store.core())),
        )
    };
    let worked = point(crate::store::Hold::Work(store.core().lease(4095)));
    assert_eq!(store.prune().unwrap(), Some(4095), "the work lease keeps its block");
    for (rows, _) in point(client(&store, 4095)) {
        let _ = rows.unwrap();
    }
    for (rows, _) in worked {
        let _ = rows.unwrap();
    }
    assert_eq!(store.prune().unwrap(), Some(8096));
    let mut read = point(client(&store, 4095));
    refused_before_first_kept(read.next().unwrap().0.unwrap_err(), 4095);
}

/// An exact point read for a client refuses a block a pass removed, and reads a kept one.
#[test]
fn a_client_exact_point_below_the_kept_history_refuses() {
    let directory = tempfile::tempdir().unwrap();
    let store = forgetting(directory.path());
    assert_eq!(store.prune().unwrap(), Some(8096));
    let exact = |block| {
        crate::import::history::point::tests::exact(
            store.core(),
            &store.chain().genesis_hash(),
            &Entry::Main(Entry::of(b"a").into_owned()),
            b"a",
            block,
            &client(&store, block),
            crate::import::history::point::Absent::Captured(None),
            crate::import::history::point::Provenance::Applied,
            &mut shukuzo_core::memory::Charge::default(),
        )
        .0
    };
    refused_before_first_kept(exact(4095).unwrap_err(), 4095);
    let _ = exact(8100).unwrap();
}

/// A client's snapshot cursor refuses a point a pass removed, and reads a kept one.
#[test]
fn a_client_snapshot_cursor_below_the_kept_history_refuses() {
    let directory = tempfile::tempdir().unwrap();
    let store = forgetting(directory.path());
    assert_eq!(store.prune().unwrap(), Some(8096));
    let snapshot = |point: u32| {
        crate::import::cursor::Rows::new(
            Arc::clone(store.core()),
            &store.chain().genesis_hash(),
            Kind::Storage(file::Storage::Snapshot(Entry::Main(Entry::of(b"a").into_owned()))),
            point..=point,
            crate::store::Hold::Read(store.core().lease(point)),
        )
        .unwrap()
    };
    refused_before_first_kept(cursor_rows(snapshot(4095)).unwrap_err(), 4095);
    let _ = cursor_rows(snapshot(8096)).unwrap();
}

/// A client's State at `block` of the current publication, its lease taken first.
fn state(store: &Store, block: u32) -> Result<crate::BlockTrie, StoreError> {
    let hold = client(store, block);
    crate::BlockTrie::new(
        crate::state::FinalizedView {
            core: Arc::clone(store.core()),
            published: store.core().published.load_full(),
            hold: Some(hold),
            at: Some(crate::block::Key { number: block, hash: header(block).hash().0 }),
            root: header(block).state_root,
            merkle: None,
            code: None,
        },
        Arc::clone(store.chain()),
        Arc::clone(store.nodes()),
        Arc::clone(store.runtimes()),
        None,
    )
}

/// `a`'s value read by a client's fresh State at `block`; cached values answer without files,
/// so the cache is emptied first.
fn state_value(store: &Store, block: u32) -> Result<Option<Vec<u8>>, StoreError> {
    store.core().values.clear();
    state(store, block)?.storage(b"a")
}

/// A client's State reads a block from the first one a removal kept as it did before the
/// removal and refuses the block below, after a reopen too. A live State keeps reading the
/// same files while removal advances the floor.
#[test]
fn a_client_state_below_the_kept_history_refuses() {
    let directory = tempfile::tempdir().unwrap();
    let store = forgetting(directory.path());
    let expected = state_value(&store, 8096).unwrap();
    let held = state(&store, 4095).unwrap();
    let read = held.storage(b"a").unwrap();
    assert_eq!(store.prune().unwrap(), Some(8096));
    refused_before_first_kept(state_value(&store, 4095).unwrap_err(), 4095);
    store.core().values.clear();
    assert_eq!(held.storage(b"a").unwrap(), read);
    drop(held);
    assert_eq!(store.prune().unwrap(), Some(8096));
    assert_eq!(state_value(&store, 8096).unwrap(), expected);
    refused_before_first_kept(state_value(&store, 8095).unwrap_err(), 8095);
    drop(store);
    let store = reopened(directory.path());
    assert_eq!(state_value(&store, 8096).unwrap(), expected);
    refused_before_first_kept(state_value(&store, 8095).unwrap_err(), 8095);
}

/// A client's rows of `a`'s changes from `block` through 8100.
fn rows_from(store: &Store, block: u32) -> Result<Vec<Read>, StoreError> {
    client_rows(store, block..=8100)
}

fn client_rows(store: &Store, blocks: RangeInclusive<u32>) -> Result<Vec<Read>, StoreError> {
    cursor_rows(
        crate::import::cursor::Rows::new(
            Arc::clone(store.core()),
            &store.chain().genesis_hash(),
            changes_of_a(),
            blocks.clone(),
            client(store, *blocks.start()),
        )
        .unwrap(),
    )
}

/// A pass records, in the transaction removing its files' references, the first block it kept:
/// every file the catalogue named for a block from it before the pass is still named and on
/// disk, no changes file it names ends below it, a client's read from it returns what it did
/// before the pass and a read below it refuses. A publication removing nothing carries the
/// record unchanged, and a reopened store reads back the same record.
#[test]
fn a_removal_records_the_first_block_whose_files_it_kept() {
    let directory = tempfile::tempdir().unwrap();
    let store = forgetting(directory.path());
    assert_eq!(store.core().published.load().published.first_kept, 0);
    let before: Vec<_> = store
        .core()
        .published
        .load()
        .published
        .catalogue
        .iter()
        .filter(|((kind, _), record)| file::domain(kind, &record.record().range).last >= 8096)
        .map(|(key, _)| key.clone())
        .collect();
    let expected = rows_from(&store, 8096).unwrap();
    assert!(!expected.is_empty(), "the window holds rows");
    assert_eq!(store.prune().unwrap(), Some(8096));
    let published = store.core().published.load_full();
    assert_eq!(published.published.first_kept, 8096);
    for key in &before {
        assert!(published.published.catalogue.contains_key(key), "{key:?} stays");
    }
    for ((kind, from), record) in published.published.catalogue.iter() {
        let file::Record { file, range, .. } = record.record();
        assert!(directory.path().join(file.name()).exists(), "{kind:?} {from}");
        if matches!(kind, Kind::Storage(file::Storage::Changes(_))) {
            assert!(file::domain(kind, range).last >= 8096, "{kind:?} {from}");
        }
    }
    drop(published);
    assert_eq!(rows_from(&store, 8096).unwrap(), expected);
    refused_before_first_kept(rows_from(&store, 8095).unwrap_err(), 8095);
    finalized_at(&store, 8100);
    assert_eq!(store.core().published.load().published.first_kept, 8096);
    drop(store);
    let store = reopened(directory.path());
    assert_eq!(store.core().published.load().published.first_kept, 8096);
    assert_eq!(rows_from(&store, 8096).unwrap(), expected);
    refused_before_first_kept(rows_from(&store, 8095).unwrap_err(), 8095);
}

/// A pass whose first block a lease lowers records that lower block, and a reopened store reads
/// it back: a client's read from it returns what it returned before the pass; below it, the read
/// refuses, though the file holding it remains.
#[test]
fn a_removal_a_lease_lowers_records_the_lowered_block() {
    let directory = tempfile::tempdir().unwrap();
    let store = forgetting(directory.path());
    let expected = rows_from(&store, 8050).unwrap();
    assert!(!expected.is_empty(), "the range holds rows");
    let lease = store.core().lease(8050);
    assert_eq!(store.prune().unwrap(), Some(8050));
    drop(lease);
    assert_eq!(store.core().published.load().published.first_kept, 8050);
    assert_eq!(rows_from(&store, 8050).unwrap(), expected);
    refused_before_first_kept(rows_from(&store, 8049).unwrap_err(), 8049);
    drop(store);
    let store = reopened(directory.path());
    assert_eq!(store.core().published.load().published.first_kept, 8050);
    assert_eq!(rows_from(&store, 8050).unwrap(), expected);
    refused_before_first_kept(rows_from(&store, 8049).unwrap_err(), 8049);
}

/// A store no pass removed from serves its history from its first files, before and after a
/// reopen.
#[test]
fn a_store_without_a_removal_serves_from_its_first_files() {
    let directory = tempfile::tempdir().unwrap();
    let store = forgetting(directory.path());
    assert_eq!(store.core().published.load().published.first_kept, 0);
    let expected = rows_from(&store, 4000).unwrap();
    assert!(!expected.is_empty(), "the first files hold rows");
    drop(store);
    let store = reopened(directory.path());
    assert_eq!(store.core().published.load().published.first_kept, 0);
    assert_eq!(rows_from(&store, 4000).unwrap(), expected);
}

/// A client's cursor inside the window reads every row a pass leaves.
#[test]
fn a_client_cursor_inside_the_window_reads_through_a_pass() {
    let directory = tempfile::tempdir().unwrap();
    let store = forgetting(directory.path());
    // reason: with both of its rows in one file, the cursor resumes in that file after the pass.
    let _ = file(&store, &changes_of_a(), 8000..=8150);
    let rows = || {
        crate::import::cursor::Rows::new(
            Arc::clone(store.core()),
            &store.chain().genesis_hash(),
            changes_of_a(),
            8096..=8150,
            client(&store, 8096),
        )
        .unwrap()
    };
    let expected = cursor_rows(rows()).unwrap();
    assert!(!expected.is_empty(), "the window holds rows");
    let mut held = rows();
    let first = held
        .read_with(&mut shukuzo_core::memory::Charge::default(), &|_| Ok(()), None)
        .unwrap()
        .unwrap();
    assert!(first.len() < expected.len(), "rows remain to read after the pass");
    assert_eq!(store.prune().unwrap(), Some(8096));
    let mut found: Vec<Read> =
        first.iter().map(|row| (row.key().to_vec(), row.payload().to_vec())).collect();
    found.extend(cursor_rows(held).unwrap());
    assert_eq!(found, expected);
}

/// A cursor whose lease is taken after block-window pruning selected the files under it, before
/// the removal commits, reads their rows: the removal's claim meets the lease, and the next
/// selection keeps what the lease reads until it drops.
#[test]
fn a_cursor_leased_between_selection_and_removal_reads_its_rows() {
    let directory = tempfile::tempdir().unwrap();
    let store = forgetting(directory.path());
    let expected = cursor_rows(cursor(&store, 4000..=4095)).unwrap();
    assert!(!expected.is_empty(), "the range holds rows");
    let (start, leased) = paused(&store, || cursor(&store, 4000..=4095));
    assert_eq!(start, Some(4000), "the next selection starts at the lease");
    assert!(has(&store, &changes_of_a(), 4000));
    assert_eq!(cursor_rows(leased).unwrap(), expected);
    assert_eq!(store.prune().unwrap(), Some(8096));
    assert!(!has(&store, &changes_of_a(), 4000));
}

/// A lease taken before the selection lowers the window's first block to its own, so the pass
/// keeps what it reads.
#[test]
fn a_cursor_leased_before_selection_reads_its_rows() {
    let directory = tempfile::tempdir().unwrap();
    let store = forgetting(directory.path());
    let expected = cursor_rows(cursor(&store, 4000..=4095)).unwrap();
    let leased = cursor(&store, 4000..=4095);
    assert_eq!(store.prune().unwrap(), Some(4000));
    assert_eq!(cursor_rows(leased).unwrap(), expected);
}

/// A lease taken after the removal reads a publication that refuses the removed blocks.
#[test]
fn a_lease_taken_after_the_removal_is_refused() {
    let directory = tempfile::tempdir().unwrap();
    let store = forgetting(directory.path());
    let entry = Entry::Main(Entry::of(b"a").into_owned());
    assert_eq!(store.prune().unwrap(), Some(8096));
    let _lease = store.core().lease(4000);
    let published = store.core().published.load_full();
    let refused = crate::availability::held(&store, &published.published, &(4000..=4095), &entry)
        .unwrap_err();
    assert_eq!(refused.kind(), ErrorKind::Unavailable);
}

/// A lease of a block inside the window taken during a pass neither holds the removal below the
/// window off nor loses its rows.
#[test]
fn a_window_lease_taken_during_a_pass_does_not_hold_it_off() {
    let directory = tempfile::tempdir().unwrap();
    let store = forgetting(directory.path());
    let expected = cursor_rows(cursor(&store, 8096..=8191)).unwrap();
    assert!(!expected.is_empty(), "the window holds rows");
    let (start, leased) = paused(&store, || cursor(&store, 8096..=8191));
    assert_eq!(start, Some(8096));
    assert!(!has(&store, &changes_of_a(), 4000));
    assert_eq!(cursor_rows(leased).unwrap(), expected);
}

/// A lease held below the window keeps the history from its block up, and pruning removes what
/// only blocks below it read.
#[test]
fn a_held_lease_below_the_window_keeps_its_history_and_lets_pruning_remove_below_it() {
    let directory = tempfile::tempdir().unwrap();
    let store = forgetting(directory.path());
    let expected = cursor_rows(cursor(&store, 8000..=8100)).unwrap();
    assert!(!expected.is_empty(), "the leased range holds rows");
    let leased = cursor(&store, 8000..=8100);
    assert_eq!(store.prune().unwrap(), Some(8000));
    assert!(!has(&store, &changes_of_a(), 4000));
    assert!(has(&store, &changes_of_a(), 8000));
    assert_eq!(cursor_rows(leased).unwrap(), expected);
}

/// A directory holds a store only once its database exists: an empty directory, as an
/// interrupted creation leaves one, holds none, so the start that creates it chooses a new store's
/// pruning.
#[test]
fn a_directory_without_a_database_holds_no_store() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("store");
    let exists = |path: &Path| Store::admit_directory(path, 64 << 20).unwrap().exists();
    assert!(!exists(&path));
    fs::create_dir(&path).unwrap();
    assert!(!exists(&path));
    drop(open(&path, recent(256)));
    assert!(exists(&path));
}

#[test]
fn the_window_changes_between_opens() {
    let directory = tempfile::tempdir().unwrap();
    let store = forgetting(directory.path());
    assert_eq!(store.prune().unwrap(), Some(8096));
    let _ = file(&store, &changes_of_a(), 8101..=8191);
    let expected = client_rows(&store, 8150..=8191).unwrap();
    assert_ne!(expected, []);
    drop(store);

    let store = open(directory.path(), recent(51));
    assert_eq!(store.pruning().states, recent(51));
    assert_eq!(store.core().published.load().published.requested_first, Some(8146));
    assert_eq!(store.core().published.load().published.first_kept, 8146);
    assert_eq!(store.window().start, 8146);
    assert!(has(&store, &changes_of_a(), 8000));
    refused_before_first_kept(client_rows(&store, 8100..=8191).unwrap_err(), 8100);
    assert_eq!(client_rows(&store, 8150..=8191).unwrap(), expected);
    drop(store);

    let store = open(directory.path(), recent(201));
    assert_eq!(store.pruning().states, recent(201));
    assert_eq!(store.core().published.load().published.requested_first, Some(7996));
    assert_eq!(store.core().published.load().published.first_kept, 8146);
    assert_eq!(store.window().start, 8146);
    refused_before_first_kept(client_rows(&store, 8100..=8191).unwrap_err(), 8100);
    assert_eq!(client_rows(&store, 8150..=8191).unwrap(), expected);
    finalized_at(&store, 8346);
    assert_eq!(store.window().start, 8146);
    finalized_at(&store, 8400);
    assert_eq!(store.window().start, 8200);
    drop(store);

    let store = Store::open(
        directory.path(),
        chain(),
        Vec::new(),
        None,
        crate::Resources {
            hasher: crate::SeedableRandomState::fixed(),
            pools: crate::Pools {
                state: Arc::new(ThreadPoolBuilder::new().num_threads(1).build().unwrap()),
                closing: Arc::new(ThreadPoolBuilder::new().num_threads(1).build().unwrap()),
                effects: crate::sync::testing::observed,
            },
            budgets: crate::Budgets { cache_bytes: 64 << 20 },
        },
        None,
        &crate::testing::RANDOMNESS,
    )
    .unwrap();
    assert_eq!(store.pruning().states, recent(201));
    assert_eq!(store.window().start, 8146);
}

#[test]
fn the_window_uses_its_publications_head_and_first_kept_block() {
    let directory = tempfile::tempdir().unwrap();
    let store = forgetting(directory.path());
    let published = store.core().published.load_full();
    removed_below(&store, 8146);
    finalized_at(&store, 8396);
    assert_eq!(
        crate::prune::window(&store, &published.published).unwrap().into_inner(),
        (8096, 8196)
    );
    assert_eq!(
        crate::prune::window(&store, &store.core().published.load_full().published)
            .unwrap()
            .into_inner(),
        (8296, 8396)
    );
}

/// A store without its recorded first kept block is refused, whether or not the open changes
/// its window: no store this binary writes lacks the row.
#[test]
fn a_store_without_a_recorded_first_kept_block_is_refused() {
    for count in [51, 201, 301] {
        let directory = tempfile::tempdir().unwrap();
        let store = forgetting(directory.path());
        assert_eq!(store.prune().unwrap(), Some(8096));
        let write = store.core().db.begin_write().unwrap();
        let _ = write
            .open_table(crate::store::METADATA)
            .unwrap()
            .remove(crate::store::FIRST_KEPT)
            .unwrap();
        write.commit().unwrap();
        drop(store);

        let refused = Store::open(
            directory.path(),
            chain(),
            Vec::new(),
            Some(Pruning { states: recent(count), blocks: recent(count) }),
            crate::Resources {
                hasher: crate::SeedableRandomState::fixed(),
                pools: crate::Pools {
                    state: Arc::new(ThreadPoolBuilder::new().num_threads(1).build().unwrap()),
                    closing: Arc::new(ThreadPoolBuilder::new().num_threads(1).build().unwrap()),
                    effects: crate::sync::testing::observed,
                },
                budgets: crate::Budgets { cache_bytes: 64 << 20 },
            },
            None,
            &crate::testing::RANDOMNESS,
        );
        assert!(matches!(refused, Err(StoreError::MissingRecord)), "{count}: {refused:?}");
    }
}

#[test]
fn narrowing_the_window_removes_old_files_and_keeps_its_rows() {
    let directory = tempfile::tempdir().unwrap();
    let store = forgetting(directory.path());
    assert_eq!(store.prune().unwrap(), Some(8096));
    let snapshot =
        Kind::Storage(file::Storage::Snapshot(Entry::Main(Entry::of(b"a").into_owned())));
    let old = [(&changes_of_a(), 8000), (&snapshot, 8096)].map(|key| {
        store
            .core()
            .published
            .load()
            .published
            .catalogue
            .get(&(key.0.clone(), key.1))
            .unwrap()
            .record()
            .file
    });
    let _ = file(&store, &snapshot, 8145..=8145);
    let _ = file(&store, &snapshot, 8146..=8146);
    let _ = file(&store, &changes_of_a(), 8101..=8191);
    head(&store, 8196);
    let expected = client_rows(&store, 8150..=8191).unwrap();
    assert_ne!(expected, []);
    drop(store);

    let store = open(directory.path(), recent(51));
    for file in &old {
        assert!(directory.path().join(file.name()).exists());
    }
    assert_eq!(store.prune().unwrap(), Some(8146));
    for file in old {
        assert!(!directory.path().join(file.name()).exists());
    }
    assert!(!has(&store, &changes_of_a(), 8000));
    assert!(!has(&store, &snapshot, 8096));
    assert!(has(&store, &snapshot, 8146));
    assert_eq!(store.core().published.load().published.first_kept, 8146);
    assert_eq!(client_rows(&store, 8150..=8191).unwrap(), expected);
    refused_before_first_kept(client_rows(&store, 8100..=8191).unwrap_err(), 8100);
    drop(store);

    let store = open(directory.path(), recent(201));
    assert_eq!(store.window().start, 8146);
    assert_eq!(store.core().published.load().published.first_kept, 8146);
    assert_eq!(client_rows(&store, 8150..=8191).unwrap(), expected);
}

#[test]
fn archive_and_window_refuse_each_other() {
    for (created, requested) in [(None, recent(10)), (recent(10), None)] {
        let directory = tempfile::tempdir().unwrap();
        drop(open(directory.path(), created));
        let Err(error) = Store::open(
            directory.path(),
            chain(),
            Vec::new(),
            Some(Pruning { states: requested, blocks: requested }),
            crate::Resources {
                hasher: crate::SeedableRandomState::fixed(),
                pools: crate::Pools {
                    state: Arc::new(ThreadPoolBuilder::new().num_threads(1).build().unwrap()),
                    closing: Arc::new(ThreadPoolBuilder::new().num_threads(1).build().unwrap()),
                    effects: crate::sync::testing::observed,
                },
                budgets: crate::Budgets { cache_bytes: 64 << 20 },
            },
            None,
            &crate::testing::RANDOMNESS,
        ) else {
            panic!("{created:?} opened as {requested:?}")
        };
        assert_eq!(error.kind(), ErrorKind::Request);
        assert!(matches!(error, StoreError::PruningMismatch { stored: _ }), "{error:?}");
        assert_eq!(open(directory.path(), created).pruning().states, created);
    }
}

/// Removal keeps the runtime facts of exactly the code identities it keeps: a removed `:code`
/// write's facts go with it, while those of a kept write and the chain's own code stay.
#[test]
fn runtime_facts_follow_the_kept_code_identities() {
    let directory = tempfile::tempdir().unwrap();
    let store = open(directory.path(), recent(101));
    seed(&store);
    let code = |kind: fn(Entry) -> file::Storage| {
        Kind::Storage(kind(Entry::Main(Entry::of(CODE).into_owned())))
    };
    let _ = file(&store, &code(file::Storage::Changes), 4000..=4095);
    let _ = file(&store, &code(file::Storage::Snapshot), 8096..=8096);
    head(&store, 8196);
    let removed = crate::code::history::hash(b"removed").0;
    let kept = crate::code::history::hash(&seeded_code()).0;
    let own = store.chain().code().hash();
    let write = store.core().db.begin_write().unwrap();
    let _ = write
        .open_table(crate::code::history::IDENTITIES)
        .unwrap()
        .insert(4001, Some(removed))
        .unwrap();
    {
        // reason: removal reads the facts of the codes it keeps, so each row is the one a code
        // that was never asked for its metadata has.
        let version = runtime::version("pruned", 1, 1, &[("Core", 4)]);
        let calls = Vec::<((String, Vec<u8>), Vec<u8>)>::new();
        let row = ((version, None::<Vec<u8>>, calls), None::<Vec<u8>>).encode();
        let mut facts = write.open_table(crate::runtime::PREPARED).unwrap();
        for hash in [removed, kept, own] {
            let _ = facts.insert(hash, row.as_slice()).unwrap();
        }
    }
    store.commit_flushed(write, store.core().facts()).unwrap();
    let _ = store.prune().unwrap();
    let read = store.core().db.begin_read().unwrap();
    let facts = read.open_table(crate::runtime::PREPARED).unwrap();
    let held: Vec<_> = facts.iter().unwrap().map(|row| row.unwrap().0.value()).collect();
    let mut expected = vec![kept, own];
    expected.sort_unstable();
    assert_eq!(held, expected);
}

/// Removing storage with unchanged code history still collects facts whose code no kept block,
/// document or override selects.
#[test]
fn runtime_facts_are_collected_without_removing_code_identities() {
    let directory = tempfile::tempdir().unwrap();
    let store = open(directory.path(), recent(101));
    seed(&store);
    let kind = Kind::Storage(file::Storage::Snapshot(Entry::Main(Entry::of(b"a").into_owned())));
    let _ = file(&store, &kind, 4095..=4095);
    let _ = file(&store, &kind, 8095..=8095);
    let _ = file(&store, &kind, 8096..=8096);
    head(&store, 8196);

    let stale = crate::code::history::hash(b"former override").0;
    let kept = crate::code::history::hash(&seeded_code()).0;
    let own = store.chain().code().hash();
    let write = store.core().db.begin_write().unwrap();
    let _ = write
        .open_table(crate::code::history::IDENTITIES)
        .unwrap()
        .insert(8150, Some(kept))
        .unwrap();
    {
        let mut facts = write.open_table(crate::runtime::PREPARED).unwrap();
        for hash in [stale, kept, own] {
            let _ = facts.insert(hash, b"facts".as_slice()).unwrap();
        }
    }
    store.commit_flushed(write, store.core().facts()).unwrap();
    let identities = || {
        store
            .core()
            .db
            .begin_read()
            .unwrap()
            .open_table(crate::code::history::IDENTITIES)
            .unwrap()
            .iter()
            .unwrap()
            .map(|row| {
                let (block, hash) = row.unwrap();
                (block.value(), hash.value())
            })
            .collect::<Vec<_>>()
    };
    let before = identities();
    assert!(has(&store, &kind, 4095));
    let _ = store.prune().unwrap();
    assert!(!has(&store, &kind, 4095));
    assert!(has(&store, &kind, 8096));
    assert_eq!(identities(), before);

    let read = store.core().db.begin_read().unwrap();
    let facts = read.open_table(crate::runtime::PREPARED).unwrap();
    let held: Vec<_> = facts.iter().unwrap().map(|row| row.unwrap().0.value()).collect();
    let mut expected = vec![kept, own];
    expected.sort_unstable();
    assert_eq!(held, expected);
}

/// The changes kind of bodies.
fn bodies() -> Kind {
    Kind::Storage(file::Storage::Changes(Entry::Extrinsics))
}

/// A store in `path` keeping `pruning`, with the files of [`forgetting`] and the body files of
/// its two file ranges.
fn keeping(path: &Path, pruning: Pruning) -> Arc<Store> {
    let store = Store::open(
        path,
        chain(),
        Vec::new(),
        Some(pruning),
        crate::Resources {
            hasher: crate::SeedableRandomState::fixed(),
            pools: crate::Pools {
                state: Arc::new(ThreadPoolBuilder::new().num_threads(1).build().unwrap()),
                closing: Arc::new(ThreadPoolBuilder::new().num_threads(1).build().unwrap()),
                effects: crate::sync::testing::observed,
            },
            budgets: crate::Budgets { cache_bytes: 64 << 20 },
        },
        None,
        &crate::testing::RANDOMNESS,
    )
    .unwrap();
    filled(&store);
    for blocks in [4000..=4095, 8000..=8100] {
        let _ = file(&store, &bodies(), blocks);
    }
    store
}

/// Bodies leave by their own count, whatever the states' window: the default keeps every body
/// where the states of the first file range leave, a count of bodies removes that range's
/// bodies where every state stays, and equal counts remove both, as one window did.
#[test]
fn bodies_leave_by_their_own_count() {
    for (states, blocks, state_files, body_files, first) in [
        (recent(101), None, false, true, Some(8096)),
        (recent(101), recent(101), false, false, Some(8096)),
        (None, recent(101), true, false, Some(0)),
        (recent(101), recent(5000), false, true, Some(8096)),
        (recent(5000), recent(101), true, false, Some(3197)),
    ] {
        let directory = tempfile::tempdir().unwrap();
        let store = keeping(directory.path(), Pruning { states, blocks });
        assert_eq!(store.prune().unwrap(), first, "{states:?} {blocks:?}");
        assert_eq!(has(&store, &changes_of_a(), 4000), state_files, "{states:?} {blocks:?}");
        assert_eq!(has(&store, &bodies(), 4000), body_files, "{states:?} {blocks:?}");
        assert!(has(&store, &changes_of_a(), 8000), "{states:?} {blocks:?}");
        assert!(has(&store, &bodies(), 8000), "{states:?} {blocks:?}");
        // reason: only the removal of states records a first kept block.
        let published = store.core().published.load_full();
        let recorded = if state_files { 0 } else { 8096 };
        assert_eq!(published.published.first_kept, recorded, "{states:?} {blocks:?}");
        assert_eq!(store.prune().unwrap(), first, "a second pass removes nothing more");
        assert_eq!(has(&store, &bodies(), 4000), body_files, "{states:?} {blocks:?}");
    }
}

/// A store keeping every state and every body removes nothing, and its pass reads no file.
#[test]
fn a_store_keeping_every_state_and_body_removes_nothing() {
    let directory = tempfile::tempdir().unwrap();
    let store = keeping(directory.path(), Pruning::default());
    crate::probe::tests::clear(crate::probe::Site::PruneCandidate);
    assert_eq!(store.prune().unwrap(), Some(0));
    assert_eq!(crate::probe::tests::counted(crate::probe::Site::PruneCandidate), 0);
    assert!(has(&store, &changes_of_a(), 4000));
    assert!(has(&store, &bodies(), 4000));
}

/// A cursor keeps the native body file it selected even after its record is removed.
#[test]
fn captured_body_releases_only_its_selected_identity() {
    let directory = tempfile::tempdir().unwrap();
    let store = keeping(directory.path(), Pruning::default());
    let head = store.finalized(None).unwrap().unwrap();
    let captured = store.blocks(&head, 4000..=4000, None).unwrap();
    let files = store.core().files.write();
    let write = store.core().db.begin_write().unwrap();
    let mut catalogue = crate::store::tests::advance(&write, FILES).unwrap();
    let mut published = store.core().facts();
    let kind = bodies();
    let retiring = [4000, 8000].map(|first| {
        let key = (kind.clone(), first);
        let file = catalogue.remove(&key).unwrap().unwrap().value().file;
        let identity = crate::pin::identity(store.core(), &key, &file).unwrap();
        published.remove(&key);
        (file, identity)
    });
    drop(catalogue);
    store.commit_flushed(write, published).unwrap();
    let [(selected, owner), (other, unrelated)] = retiring;
    owner.retire();
    unrelated.retire();
    drop((owner, unrelated));
    super::retired(&store, &files).unwrap();
    drop(files);
    assert!(!directory.path().join(other.name()).exists());
    assert!(directory.path().join(selected.name()).exists());
    assert_eq!(
        captured.bodies(4000..=4000, &mut shukuzo_core::memory::Charge::default()).unwrap(),
        BTreeMap::from([(4000, Vec::new())]),
    );
    drop(captured);
    super::retired(&store, &store.core().files.write()).unwrap();
    assert!(!directory.path().join(selected.name()).exists());
}

/// Two history captures survive retirement of their selected state file. The unrelated file
/// leaves on the same pass, and the selected file leaves only after the last capture drops.
#[test]
fn a_history_keeps_only_its_selected_native_files() {
    let directory = tempfile::tempdir().unwrap();
    let store = keeping(directory.path(), Pruning::default());
    let head = store.finalized(None).unwrap().unwrap();
    let kind = changes_of_a();
    let entry = Entry::Main(Entry::of(b"a").into_owned());
    let blocks = 4000..=4000;
    let inputs = [crate::import::Requested {
        entries: Some(std::collections::BTreeSet::from([entry])),
        blocks: blocks.clone(),
    }];
    let first = store.history(&head, &inputs, None).unwrap();
    let last = store.history(&head, &inputs, None).unwrap();
    let read = |view: &crate::import::History| {
        let mut rows = view.scan(&kind, blocks.clone()).unwrap();
        rows.read_with(&mut shukuzo_core::memory::Charge::default(), &|_| Ok(()), None)
            .unwrap()
            .expect("the changes file holds a row")
    };
    let expected = read(&first);
    assert_eq!(expected.len(), 1);
    let files = store.core().files.write();
    let write = store.core().db.begin_write().unwrap();
    let mut catalogue = crate::store::tests::advance(&write, FILES).unwrap();
    let mut published = store.core().facts();
    let retired = [4000, 8000].map(|from| {
        let key = (kind.clone(), from);
        let file = catalogue.remove(&key).unwrap().unwrap().value().file;
        let identity = crate::pin::identity(store.core(), &key, &file).unwrap();
        published.remove(&key);
        (directory.path().join(file.name()), identity)
    });
    drop(catalogue);
    store.commit_flushed(write, published).unwrap();
    let [(selected, selected_identity), (other, other_identity)] = retired;
    selected_identity.retire();
    other_identity.retire();
    drop((selected_identity, other_identity));
    super::retired(&store, &files).unwrap();
    drop(files);
    assert!(!other.exists());
    assert!(selected.exists());
    assert_eq!(read(&first), expected);
    drop(first);
    super::retired(&store, &store.core().files.write()).unwrap();
    assert!(selected.exists());
    assert_eq!(read(&last), expected);
    drop(last);
    super::retired(&store, &store.core().files.write()).unwrap();
    assert!(!selected.exists());
}

/// A body a reader leases stays below the count of bodies and leaves once the lease drops, and a
/// body of a block validation has yet to execute stays whatever the count.
#[test]
fn held_bodies_stay_below_their_count() {
    let pruning = Pruning { states: None, blocks: recent(101) };
    let directory = tempfile::tempdir().unwrap();
    let store = keeping(directory.path(), pruning.clone());
    let lease = store.core().lease(4050);
    assert_eq!(store.prune().unwrap(), Some(0));
    assert!(has(&store, &bodies(), 4000), "a lease at 4050 keeps the body file holding it");
    drop(lease);
    assert_eq!(store.prune().unwrap(), Some(0));
    assert!(!has(&store, &bodies(), 4000));
    drop(store);

    // reason: with its history head at 4050, validation has yet to execute the blocks through
    // 4049, whose bodies the first range's file holds.
    let directory = tempfile::tempdir().unwrap();
    let store = keeping(directory.path(), pruning);
    let write = store.core().db.begin_write().unwrap();
    let _ = write
        .open_table(crate::store::METADATA)
        .unwrap()
        .insert(crate::store::HISTORY_HEAD, 4050)
        .unwrap();
    store.commit_flushed(write, store.core().facts()).unwrap();
    assert_eq!(store.core().published.load().published.unvalidated, Some(0..=4049));
    assert_eq!(store.prune().unwrap(), Some(0));
    assert!(has(&store, &bodies(), 4000), "unexecuted blocks keep their bodies");
}

/// Typed ranges join where they overlap or touch and stay apart across a gap.
#[test]
fn typed_ranges_join_only_where_they_touch() {
    let mut typed = vec![10..=19, 0..=9, 41..=50, 5..=12, 30..=39, 31..=35];
    crate::prune::coalesce(&mut typed);
    assert_eq!(typed, [0..=19, 30..=39, 41..=50]);
}

/// Startup collects only regular files under content names: a FIFO with such a name stays.
#[test]
fn startup_leaves_a_content_named_fifo() {
    use std::os::unix::fs::FileTypeExt as _;

    let directory = tempfile::tempdir().unwrap();
    drop(open(directory.path(), None));
    let fifo = directory.path().join("d".repeat(64));
    shukuzo_test_utils::directory::fifo(&fifo);
    let store = open(directory.path(), None);
    assert!(fs::symlink_metadata(&fifo).unwrap().file_type().is_fifo());
    drop(store);
}
