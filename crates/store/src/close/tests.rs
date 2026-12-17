use core::ops::RangeInclusive;
use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::io::{Read as _, Seek as _, SeekFrom, Write as _};
use std::sync::Arc;

use frame_metadata::v14;
use parity_scale_codec::Encode;
use redb::{
    ReadableDatabase as _, ReadableTable as _, ReadableTableMetadata as _, TableDefinition,
};
use sc_client_api::backend::{Backend as _, BlockImportOperation as _, NewBlockState};
use shukuzo_core::block::Header;
use shukuzo_core::merkle::testing::RawRow;
use shukuzo_core::merkle::{Entry, MerkleValues, StorageBytes};
use sp_core::Pair as _;
use sp_runtime::generic::Preamble;
use sp_runtime::traits::{BlakeTwo256, Hash as _};
use sp_runtime::{MultiAddress, OpaqueExtrinsic};
use sp_state_machine::Backend as _;
use sp_storage::{ChildInfo, StateVersion, well_known_keys};

use crate::availability::Provenance;
use crate::availability::tests::caused_by;
use crate::code::history::{CodeHash, Family as _, HeapPages};
use crate::file::packed::{Packed, RegionKey, RegionRole};
use crate::file::{self, File, Kind};
use crate::generation::KeyRef;
use crate::store::backend::tests::{self, Signed};
use crate::{Store, StoreError, close};

const BLOCKS_PER_FILE: u32 = 32;

mod bodies;
pub(crate) mod files;
mod packed;
mod replacement;
mod reverse;
mod vectors;

#[test]
fn replacement_captures_partial_sources_without_retiring_them() {
    let directory = shukuzo_test_utils::directory::scratch();
    let store =
        crate::store::tests::open(directory.path(), &[shukuzo_test_support::spec::small_genesis()]);
    let kind = Kind::Chain(file::Chain::Merkle);
    let install = |record: file::Record| {
        let write = store.core().db.begin_write().unwrap();
        let mut next = store.core().facts();
        next.insert(store.core(), &(kind.clone(), 1), &record).unwrap();
        let _ = crate::store::tests::advance(&write, crate::store::FILES)
            .unwrap()
            .insert((kind.clone(), 1), record)
            .unwrap();
        store.commit_flushed(write, next).unwrap();
    };
    let original = native_record(
        &store,
        &kind,
        file::Range::Changes(1..=5),
        vec![
            file::raw::storage(b"a", 1, Some(StorageBytes::inline(b"old")), file::READ_BYTES)
                .unwrap(),
        ],
    );
    let original_file = original.file;
    install(original);
    let capture = || close::removed(store.core(), &kind, 3..=4).unwrap();
    let truncated = native_record(
        &store,
        &kind,
        file::Range::Changes(1..=4),
        vec![
            file::raw::storage(b"a", 1, Some(StorageBytes::inline(b"short")), file::READ_BYTES)
                .unwrap(),
        ],
    );
    let mut same_start = close::removed(store.core(), &kind, 1..=4).unwrap();
    let write = store.core().db.begin_write().unwrap();
    let mut files = write.open_table(crate::store::FILES).unwrap();
    let before = files.get((kind.clone(), 1)).unwrap().unwrap().value();
    let mut next = store.core().facts();
    let error =
        close::replace(store.core(), &mut files, &mut next, &kind, &truncated, &mut same_start)
            .unwrap_err();
    assert_eq!(error.kind(), crate::ErrorKind::Request);
    assert_eq!(
        files.get((kind.clone(), 1)).unwrap().unwrap().value(),
        before,
        "a replacement with the same start must keep the source's later blocks"
    );
    drop(files);
    drop(write);
    drop(same_start);
    let held = capture();
    assert!(held.keys().next().is_none(), "a partial source is not replaced");
    assert!(
        held.matches(
            &store.core().db.begin_read().unwrap().open_table(crate::store::FILES).unwrap()
        )
        .unwrap(),
        "an unchanged partial source is a lawful overlapping history input"
    );
    held.retire();
    assert!(
        store.core().retired.lock().as_slice().is_empty(),
        "keeping a partial source never retires its identity"
    );
    assert!(store.core().directory.join(original_file.name()).exists());
    let held = capture();
    let changed = native_record(
        &store,
        &kind,
        file::Range::Changes(1..=6),
        vec![
            file::raw::storage(b"a", 1, Some(StorageBytes::inline(b"changed")), file::READ_BYTES)
                .unwrap(),
        ],
    );
    install(changed);
    assert!(
        !held
            .matches(
                &store.core().db.begin_read().unwrap().open_table(crate::store::FILES).unwrap()
            )
            .unwrap(),
        "a changed partial source requires preparation again"
    );
}

/// The bytes of one file of `kind` over `blocks` that closing's writer gives over `store`'s
/// committed rows, or `None` where the writer writes none.
pub(crate) fn written(
    store: &Store,
    kind: &Kind,
    blocks: RangeInclusive<u32>,
) -> Result<Option<Vec<u8>>, StoreError> {
    let state = crate::store::tests::state(store)?;
    let range = match kind {
        Kind::Storage(file::Storage::Snapshot(_)) => file::Range::Snapshot(*blocks.start()),
        Kind::Storage(_) | Kind::Chain(_) => file::Range::Changes(blocks),
    };
    let mut output = tempfile::NamedTempFile::new()
        .map_err(crate::error::access(std::path::Path::new("written")))?;
    close::write(store, &state, kind, range, output.as_file_mut())?
        .map(|_| fs::read(output.path()).map_err(StoreError::Read))
        .transpose()
}

/// Whether `store`'s catalogue records `(kind, from)` as a kept segment.
pub(crate) fn segment(store: &Store, kind: &Kind, from: u32) -> bool {
    store
        .core()
        .published
        .load()
        .published
        .catalogue
        .get(&(kind.clone(), from))
        .is_some_and(|record| matches!(record.record().range, file::Range::Segment(_)))
}

/// One logical change a test segment holds: a main, child or Merkle key's value at a block.
#[derive(Debug, Clone)]
pub(crate) struct Change {
    child: Option<Vec<u8>>,
    merkle: bool,
    key: Vec<u8>,
    block: u32,
    value: Option<StorageBytes<Vec<u8>>>,
}

/// The change of `key` to `value` at `block`.
pub(crate) fn change(
    key: KeyRef<'_>,
    block: u32,
    value: Option<StorageBytes<&[u8]>>,
) -> Result<Change, StoreError> {
    let (child, merkle, key) = match key {
        KeyRef::Storage { child, key } => (child.map(<[u8]>::to_vec), false, key.to_vec()),
        KeyRef::Merkle(key) => (None, true, key.to_vec()),
    };
    Ok(Change { child, merkle, key, block, value: value.map(StorageBytes::into_owned) })
}

/// Future changes of a test store whose flat tables remain at its snapshot, recorded as a drain
/// records them: one kept segment pair per file range, from the block after the range's last
/// segment through its last change; each range's close applies them to the flat rows.
pub(crate) fn segment_rows(store: &Store, changes: Vec<Change>) -> Result<(), StoreError> {
    segments(store, changes, None)
}

/// Writes one segment without changes from the block after `store`'s last segment through
/// `end`, as the small closes of blocks that changed nothing do.
pub(crate) fn segment_through(store: &Store, end: u32) -> Result<(), StoreError> {
    segments(store, Vec::new(), Some(end))
}

type BlockRows = (
    sp_state_machine::StorageCollection,
    sp_state_machine::ChildStorageCollection,
    crate::unfinalized::MerkleDelta,
);

fn segments(store: &Store, changes: Vec<Change>, end: Option<u32>) -> Result<(), StoreError> {
    let blocks_per_file = store.chain().blocks_per_file();
    let mut ranges = BTreeMap::<u32, Vec<Change>>::new();
    if let Some(end) = end {
        let _ = ranges.insert(end / blocks_per_file, Vec::new());
    }
    for change in changes {
        ranges.entry(change.block / blocks_per_file).or_default().push(change);
    }
    for (range, changes) in ranges {
        let last = changes
            .iter()
            .map(|change| change.block)
            .chain(end.map(|end| end.min((range + 1) * blocks_per_file - 1)))
            .max()
            .unwrap();
        let published = store.core().published.load_full();
        let merkle = Kind::Chain(file::Chain::Merkle);
        let start = range * blocks_per_file;
        // reason: a store with no closing frontier yet takes its first segment at the first
        // changed block.
        let origin = match close::start(&published.read, blocks_per_file)? {
            Some(start) => start.changes(),
            None => changes.iter().map(|change| change.block).min().unwrap().max(1),
        };
        let first = match published.published.catalogue.range(&merkle, start..=last).next_back() {
            Some((_, record)) => record.record().range.blocks().end() + 1,
            None => start.max(origin),
        };
        if first > last {
            continue;
        }
        let merkle = Kind::Chain(file::Chain::Merkle);
        let recorded = crate::state::kept::holding::flat_available(&published.published, first - 1)
            || published
                .published
                .catalogue
                .range(&merkle, ..=first - 1)
                .next_back()
                .is_some_and(|(_, record)| *record.record().range.blocks().end() >= first - 1);
        // reason: a test store with no recorded inventory at the block before its first
        // segment holds only its flat Merkle table, which the segment takes as its parent.
        let parent = if recorded {
            crate::state::kept::merkle(
                &crate::state::kept::Publication::current(store.core()),
                first - 1,
                None,
                &store.chain().genesis_hash(),
            )?
            .0
        } else {
            published.published.drained_merkle.clone()
        };
        drop(published);
        let mut blocks = (first..=last).map(|_| BlockRows::default()).collect::<Vec<_>>();
        let mut identities = Vec::new();
        let mut hashed = BTreeSet::new();
        for change in changes {
            let (main, children, merkle) = &mut blocks[(change.block - first) as usize];
            if !change.merkle
                && change.value.as_ref().is_some_and(|StorageBytes { hashed, bytes: _ }| *hashed)
            {
                let _ = hashed.insert(change.block);
            }
            if change.merkle {
                merkle.push((Entry::of(&change.key).into_owned(), change.value));
                continue;
            }
            let value = change.value.map(|value| value.bytes);
            if let Some(child) = change.child {
                match children.iter_mut().find(|(held, _)| *held == child) {
                    Some((_, rows)) => rows.push((change.key, value)),
                    None => children.push((child, vec![(change.key, value)])),
                }
            } else {
                if change.key == well_known_keys::CODE {
                    identities
                        .push((change.block, value.as_deref().map(crate::code::history::hash)));
                }
                main.push((change.key, value));
            }
        }
        // reason: a block's state version decides which of its storage values are hashed, so
        // each block takes the version its rows' hashed flags name. Its rows take the key order
        // of an SDK change set.
        let blocks = blocks
            .into_iter()
            .zip(first..=last)
            .map(|((mut main, mut children, mut merkle), number)| {
                main.sort_by(|left, right| left.0.cmp(&right.0));
                children.sort_by(|left, right| left.0.cmp(&right.0));
                for (_, rows) in &mut children {
                    rows.sort_by(|left, right| left.0.cmp(&right.0));
                }
                merkle.sort_by(|left, right| left.0.bytes().cmp(right.0.bytes()));
                let version =
                    if hashed.contains(&number) { StateVersion::V1 } else { StateVersion::V0 };
                crate::changes::Changes::try_new(number, version, main, children, &merkle).unwrap()
            })
            .collect::<Vec<_>>();
        let blocks = blocks.into_iter().map(Arc::new).collect::<Vec<_>>();
        let written = close::segment::write(store, &blocks, &parent)?;
        close::synced(&store.core().directory, &store.core().writes);
        let mut removed = Vec::new();
        for file in &written {
            close::checked(store.core(), &file.record.file);
            removed.push(close::removed(store.core(), &file.kind, file.record.range.blocks())?);
        }
        let _files = store.core().files.write();
        let _writing = store.core().writing.lock();
        let write = store.core().db.begin_write()?;
        close::record(store, write, written, removed, None, |write, _, _, _| {
            let mut table = write.open_table(crate::code::history::IDENTITIES)?;
            for (block, hash) in identities {
                crate::code::history::record::<CodeHash>(&mut table, block, hash)?;
            }
            Ok(Vec::new())
        })?;
    }
    Ok(())
}

/// Decodes native writer output, including synthetic ranges used only by writer tests.
pub(crate) fn native(bytes: &[u8]) -> (Kind, file::Range, Vec<file::raw::Row>) {
    selected_native(bytes, None)
}

pub(crate) fn selected_native(
    bytes: &[u8],
    source: Option<(&Kind, u32)>,
) -> (Kind, file::Range, Vec<file::raw::Row>) {
    let (reader, (kind, range, _)) = selected_pages(bytes, source);
    let domain = file::domain(&kind, &range);
    let rows = file::raw::paged::rows::KeyRows::new(reader, domain.blocks(), None);
    (kind, range, crate::tests::read_rows(rows).unwrap())
}

/// The paged region of the writer output selected by its catalogue identity.
pub(crate) fn selected_pages(
    bytes: &[u8],
    source: Option<(&Kind, u32)>,
) -> (file::raw::Pages<'static>, (Kind, file::Range, u32)) {
    let mut output = tempfile::tempfile().unwrap();
    output.write_all(bytes).unwrap();
    output.rewind().unwrap();
    let identity = File::import(&mut output).unwrap();
    let crc = u32::from_le_bytes(bytes[bytes.len() - 4..].try_into().unwrap());
    let (_, binding) =
        file::packed::Directory::declared(&output, &identity, crc, 64 << 20).unwrap();
    let chain = sp_core::H256::from_slice(&binding[..32]);
    let blocks_per_file = u32::from_le_bytes(binding[binding.len() - 4..].try_into().unwrap());
    let mut charge = crate::store::tests::budget().charge(0).unwrap();
    file::testing::native_at(output, &identity, &chain, &mut charge, blocks_per_file, source)
        .unwrap()
}

#[test]
fn body_reader_is_bounded() {
    let directory = shukuzo_test_utils::directory::scratch();
    let database = redb::Database::create(directory.path().join("body.redb")).unwrap();
    let header = Header {
        number: 1,
        parent_hash: Default::default(),
        state_root: Default::default(),
        extrinsics_root: Default::default(),
        digest: Default::default(),
    };
    let body = [OpaqueExtrinsic::from_bytes(&vec![7_u8].encode()).unwrap()];
    let transaction = database.begin_write().unwrap();
    crate::block::insert(
        &mut transaction.open_table(crate::block::BLOCKS).unwrap(),
        &mut transaction.open_table(crate::block::BODIES).unwrap(),
        &sp_core::H256::zero(),
        &header,
        Some(&(StateVersion::V0, &body.as_slice().encode())),
        [],
        0,
    )
    .unwrap();
    transaction.commit().unwrap();
    let read = database.begin_read().unwrap();
    let block_rows = read.open_table(crate::block::BLOCKS).unwrap();
    let body_rows = read.open_table(crate::block::BODIES).unwrap();
    let mut reader =
        close::extrinsics::rows(&block_rows, &body_rows, 1..=1, 1, &[], file::READ_BYTES).unwrap();
    assert_eq!(reader.next().unwrap().unwrap().block, 1);
    assert!(reader.next().is_none());
    let error = close::extrinsics::rows(&block_rows, &body_rows, 1..=1, 1, &[], 1)
        .unwrap()
        .next()
        .unwrap()
        .unwrap_err();
    assert_eq!(error.kind(), crate::ErrorKind::Exhausted);
}

#[test]
fn changes_refuse_an_incompatible_table() {
    let directory = shukuzo_test_utils::directory::scratch();
    let store = open(directory.path(), &[shukuzo_test_support::spec::small_genesis()]);
    seed(&store);
    let write = store.core().state.begin_write().unwrap();
    let _ = write.delete_table(crate::store::counts::LIVE).unwrap();
    let _ = write.open_table(TableDefinition::<u32, u32>::new("live_counts")).unwrap();
    write.commit().unwrap();
    assert!(
        matches!(store.close(), Err(ref error) if error.kind() == crate::ErrorKind::Damaged && caused_by::<redb::Error>(error))
    );
    assert!(records(&store).is_empty());
}

fn values(number: u32, first: Option<&[u8]>) -> Vec<RawRow> {
    let mut rows =
        vec![RawRow { key: b"b".to_vec(), value: StorageBytes::inline(b"neighbour".to_vec()) }];
    if let Some(first) = first {
        rows.push(RawRow { key: b"a".to_vec(), value: StorageBytes::inline(first.to_vec()) });
    }
    if number < 31 {
        rows.push(RawRow { key: b"d".to_vec(), value: StorageBytes::inline(b"deleted".to_vec()) });
    }
    if number >= 30 {
        let child = ChildInfo::new_default(b"child");
        let root =
            BlakeTwo256::trie_root(vec![(b"c".to_vec(), b"child".to_vec())], StateVersion::V0);
        rows.push(RawRow {
            key: child.prefixed_storage_key().to_vec(),
            value: StorageBytes::inline(root.encode()),
        });
    }
    rows.sort_unstable_by(|left, right| left.key.cmp(&right.key));
    rows
}
fn merkle(rows: &[RawRow]) -> MerkleValues {
    let mut nodes = sp_trie::MemoryDB::<BlakeTwo256>::default();
    let root = shukuzo_core::merkle::testing::rebuild(&mut nodes, rows).unwrap();
    let entries = rows
        .iter()
        .map(|row| crate::store::tests::entry_key(&row.key))
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect::<Vec<_>>();
    let merkle = crate::store::tests::merkle_from_trie(&nodes, &root, &entries);
    assert_eq!(merkle.root(), root);
    merkle
}
fn seeded_headers() -> Vec<Header> {
    let mut parent = sp_core::H256::zero();
    (28_u32..=31)
        .map(|number| {
            let first = if number == 28 { b"old".to_vec() } else { number.to_le_bytes().to_vec() };
            let body =
                [OpaqueExtrinsic::from_bytes(&number.to_le_bytes().to_vec().encode()).unwrap()];
            let header = Header {
                number,
                parent_hash: parent,
                state_root: merkle(&values(number, Some(&first))).root(),
                extrinsics_root: BlakeTwo256::ordered_trie_root(
                    body.iter().map(Encode::encode).collect(),
                    StateVersion::V0,
                ),
                digest: Default::default(),
            };
            parent = header.hash();
            header
        })
        .collect()
}
pub(crate) fn open(
    path: &std::path::Path,
    _forks: &[sc_consensus_grandpa::AuthoritySetHardFork<shukuzo_core::block::Block>],
) -> Arc<Store> {
    let header = seeded_headers().pop().unwrap();
    crate::store::tests::open(
        path,
        &[shukuzo_test_support::spec::fork(0, (header.hash(), header.number))],
    )
}
pub(crate) fn native_record(
    store: &Store,
    kind: &Kind,
    range: file::Range,
    rows: Vec<file::raw::Row>,
) -> file::Record {
    let pending = shukuzo_test_utils::directory::scratch();
    let mut output = tempfile::NamedTempFile::new().unwrap();
    let file = file::write_test(
        output.as_file_mut(),
        pending.path(),
        store.chain(),
        kind,
        &range,
        &rows,
        64 << 20,
    )
    .unwrap();
    let _ = output.seek(SeekFrom::End(-4)).unwrap();
    let mut crc = [0; 4];
    output.read_exact(&mut crc).unwrap();
    let _ = fs::copy(output.path(), store.core().directory.join(file.name())).unwrap();
    file::Record {
        file,
        range,
        crc: u32::from_le_bytes(crc),
        writes: file::LogicalWrites::default(),
    }
}

pub(crate) fn snapshot(store: &Store, kind: Kind, range: file::Range, rows: Vec<file::raw::Row>) {
    let code = if kind == Kind::Chain(file::Chain::Merkle) {
        let first = file::domain(&kind, &range).first;
        let value = rows
            .iter()
            .find(|row| row.block == first && row.key() == well_known_keys::CODE)
            .and_then(|row| file::storage(row.payload()).unwrap());
        Some((first, crate::code::history::authenticated_value(value.as_ref())))
    } else {
        None
    };
    let record = native_record(store, &kind, range, rows);
    let from = *record.range.blocks().start();
    let write = store.core().db.begin_write().unwrap();
    if let Some((block, hash)) = code {
        crate::code::history::record::<CodeHash>(
            &mut write.open_table(crate::code::history::IDENTITIES).unwrap(),
            block,
            hash,
        )
        .unwrap();
    }

    let mut publication = store.core().facts();
    let key = (kind.clone(), from);
    publication.insert(store.core(), &key, &record).unwrap();
    let _ = crate::store::tests::advance(&write, crate::store::FILES)
        .unwrap()
        .insert(key, record)
        .unwrap();
    store.commit_flushed(write, publication).unwrap();
}

/// Installs the drained state at `number` as the drains through it leave it: its Merkle values,
/// resume point and drained block. The flat rows keep the applied state, which each range's
/// close applies its segments to.
fn install_drained(store: &Store, number: u32, rows: &[RawRow], header: &Header) {
    let write = store.core().db.begin_write().unwrap();
    let _ = write
        .open_table(crate::store::RESUME)
        .unwrap()
        .insert(0, (number, header.hash().0))
        .unwrap();
    crate::store::tests::seed_slots(store, &write, 28..=header.number);
    let _ = write.open_table(crate::store::DRAINED).unwrap().insert((), (number, 0)).unwrap();
    let mut facts = store.core().facts();
    facts.drained_merkle = merkle(rows);
    store.commit_flushed(write, facts).unwrap();
    crate::store::tests::overlay(store, merkle(rows));
    let mut published = store.core().facts();
    published.held = crate::state::held::tests::over(number);
    store.core().install(store.core().opened(published).unwrap());
}
/// Names the absent `:code` and `:heappages` of the state at `block` in code history.
pub(crate) fn absent_runtime_code(write: &redb::WriteTransaction, block: u32) {
    close::testing::publish::<CodeHash>(
        &mut write.open_table(CodeHash::TABLE).unwrap(),
        close::testing::Sourced::Snapshot { from: block, identity: None },
    )
    .unwrap();
    close::testing::publish::<HeapPages>(
        &mut write.open_table(HeapPages::TABLE).unwrap(),
        close::testing::Sourced::Snapshot { from: block, identity: None },
    )
    .unwrap();
}

pub(crate) fn seed(store: &Store) {
    let headers = seeded_headers();
    let mut authorities = store.authority_set();
    let _ = authorities.advance(&headers[3..], None).unwrap().unwrap();
    let write = store.core().db.begin_write().unwrap();
    authorities.write(&write, crate::store::Recorder::Client).unwrap();
    for header in &headers[1..] {
        let body = vec![
            OpaqueExtrinsic::from_bytes(&header.number.to_le_bytes().to_vec().encode()).unwrap(),
        ];
        crate::block::insert(
            &mut write.open_table(crate::block::BLOCKS).unwrap(),
            &mut write.open_table(crate::block::BODIES).unwrap(),
            &header.hash(),
            header,
            Some(&(StateVersion::V0, &body.encode())),
            [],
            0,
        )
        .unwrap();
    }
    // reason: as bootstrap names them, code history names the absent `:code` and `:heappages`
    // of the state at 28.
    absent_runtime_code(&write, 28);
    let _ = write
        .open_table(crate::store::KEY_LOOKUP)
        .unwrap()
        .insert(headers[0].hash().0, 28)
        .unwrap();
    store.commit_flushed(write, store.core().facts()).unwrap();
    store.replace_authorities(authorities);
    let parent = values(28, Some(b"old"));
    // reason: the flat rows hold the snapshot's state, as a state import leaves them, which the
    // range's close applies its segments to.
    crate::store::tests::stated(store, |write| {
        let mut state = crate::state::flat::Trie::open(write, &crate::state::flat::MAIN).unwrap();
        let mut live = write.open_table(crate::store::counts::LIVE).unwrap();
        for RawRow { key, value: StorageBytes { hashed, bytes: value } } in &parent {
            crate::state::flat::tests::set(
                &mut state,
                &key.as_slice(),
                Some(StorageBytes { hashed: *hashed, bytes: value.as_slice() }),
                crate::state::flat::History::at(28),
            );
            let _ = live
                .insert(Entry::Main(Entry::of(key).into_owned()).encode().as_slice(), 1)
                .unwrap();
        }
        crate::store::tests::applied_header(write, &headers[0]);
    });
    snapshot(
        store,
        Kind::Chain(file::Chain::Merkle),
        file::Range::Snapshot(28),
        parent
            .iter()
            .map(|RawRow { key, value: StorageBytes { hashed, bytes: value } }| {
                file::raw::storage(
                    key,
                    28,
                    Some(StorageBytes { hashed: *hashed, bytes: value }),
                    file::READ_BYTES,
                )
                .unwrap()
            })
            .collect(),
    );
    snapshot(
        store,
        Kind::Chain(file::Chain::Block),
        file::Range::Changes(28..=28),
        vec![file::raw::block(28, &headers[0].encode(), None, file::READ_BYTES).unwrap()],
    );
    let mut rows = Vec::new();
    for number in 29_u32..=31 {
        for key in [KeyRef::Storage { child: None, key: b"a" }, KeyRef::Merkle(b"a")] {
            rows.push(
                change(key, number, Some(StorageBytes::inline(&number.to_le_bytes()))).unwrap(),
            );
        }
    }
    for key in [KeyRef::Storage { child: None, key: b"d" }, KeyRef::Merkle(b"d")] {
        rows.push(change(key, 31, None).unwrap());
    }
    rows.push(
        change(
            KeyRef::Storage { child: Some(b"child"), key: b"c" },
            30,
            Some(StorageBytes::inline(b"child")),
        )
        .unwrap(),
    );
    let child = values(30, Some(&30_u32.to_le_bytes()))
        .into_iter()
        .find(|row| row.key.starts_with(well_known_keys::DEFAULT_CHILD_STORAGE_KEY_PREFIX))
        .unwrap();
    rows.push(
        change(KeyRef::Storage { child: None, key: &child.key }, 30, Some(child.value.as_slice()))
            .unwrap(),
    );
    let committed = merkle(&values(30, Some(&30_u32.to_le_bytes())));
    let (index, commitment) = committed
        .elements()
        .iter()
        .enumerate()
        .find(|(_, element)| element.key() == well_known_keys::DEFAULT_CHILD_STORAGE_KEY_PREFIX)
        .unwrap();
    // reason: segment Merkle deltas carry standalone suffix roots, as State::apply produces;
    // a positioned ChildRoots node would reconstruct a different historical state.
    let (changed, _) = shukuzo_core::merkle::closest_descendant(
        commitment.key(),
        committed.depth(index),
        commitment.key().len() * 2,
        commitment.value().bytes,
    )
    .unwrap();
    rows.push(
        change(KeyRef::Merkle(commitment.key()), 30, Some(StorageBytes::inline(&changed))).unwrap(),
    );
    segment_rows(store, rows).unwrap();
    install_drained(store, 31, &values(31, Some(&31_u32.to_le_bytes())), &headers[3]);
}

fn records(store: &Store) -> BTreeMap<(Kind, u32), File> {
    store
        .core()
        .db
        .begin_read()
        .unwrap()
        .open_table(crate::store::FILES)
        .unwrap()
        .iter()
        .unwrap()
        .map(|row| {
            let (key, value) = row.unwrap();
            (key.value(), value.value().file)
        })
        .filter(|((kind, from), _)| *from > 28 && !segment(store, kind, *from))
        .collect()
}

fn unchanged(store: &Store) {
    assert!(records(store).is_empty());
    let read = store.core().db.begin_read().unwrap();
    assert_eq!(read.open_table(crate::block::BLOCKS).unwrap().len().unwrap(), 3);
    assert_eq!(
        read.open_table(crate::store::FILES)
            .unwrap()
            .iter()
            .unwrap()
            .filter(|row| !matches!(row.as_ref().unwrap().1.value().range, file::Range::Segment(_)))
            .count(),
        2,
        "closing records nothing beside the prerequisites and segments"
    );
    assert_eq!(crate::store::resume(&read).unwrap().committed.unwrap().number(), 31);
    assert_eq!(store.state().unwrap().storage(b"a").unwrap(), Some(31_u32.to_le_bytes().to_vec()));
}
fn closed(store: &Store) {
    let records = records(store);
    for kind in [Kind::Chain(file::Chain::Merkle), Kind::Chain(file::Chain::Block)] {
        assert!(records.contains_key(&(kind, 29)));
    }
    for entry in [
        Entry::Main(Entry::of(b"a").into_owned()),
        Entry::Main(Entry::of(b"d").into_owned()),
        Entry::Main(Entry::of(well_known_keys::DEFAULT_CHILD_STORAGE_KEY_PREFIX).into_owned()),
        Entry::Child(b"child".as_slice().into()),
        Entry::Extrinsics,
    ] {
        assert!(
            records.contains_key(&(Kind::Storage(file::Storage::Changes(entry.clone())), 29)),
            "{entry:?}"
        );
        assert_eq!(
            records.contains_key(&(Kind::Storage(file::Storage::Snapshot(entry.clone())), 31)),
            entry != Entry::Extrinsics
        );
    }
    for ((kind, from), file) in records {
        let bytes = fs::read(store.core().directory.join(file.name())).unwrap();
        assert_eq!(File::import(&mut bytes.as_slice()).unwrap(), file);
        let (found, range, rows) = selected_native(&bytes, Some((&kind, from)));
        assert_eq!(found, kind);
        assert_eq!(*range.blocks().start(), from);
        assert_eq!(*range.blocks().end(), 31);
        let expected = match &kind {
            Kind::Chain(file::Chain::Merkle) => 8,
            Kind::Chain(file::Chain::Block) => 3,
            Kind::Storage(file::Storage::Changes(entry))
                if *entry == Entry::Main(Entry::of(b"a").into_owned())
                    || *entry == Entry::Extrinsics =>
            {
                3
            }
            Kind::Storage(file::Storage::Changes(_)) => 1,
            Kind::Storage(file::Storage::Snapshot(entry)) => usize::from(
                *entry != Entry::Main(Entry::of(b"d").into_owned())
                    && *entry != Entry::Main(Entry::of(well_known_keys::CODE).into_owned())
                    && *entry != Entry::Main(Entry::of(well_known_keys::HEAP_PAGES).into_owned()),
            ),
        };
        assert_eq!(rows.len(), expected, "{kind:?}");
    }
    let read = store.core().db.begin_read().unwrap();
    assert_eq!(read.open_table(crate::block::BLOCKS).unwrap().len().unwrap(), 0);
    assert_eq!(crate::store::resume(&read).unwrap().committed.unwrap().number(), 31);
    assert!(match fs::read_dir(store.core().directory.join("pending")) {
        Ok(mut entries) => entries.next().is_none(),
        Err(error) => error.kind() == std::io::ErrorKind::NotFound,
    });
}

/// SDK `finalize_block` runs under the import lock its caller holds, and the history importer
/// holds its upgradable read so readers proceed; closing completes under either.
#[test]
#[expect(
    clippy::disallowed_methods,
    reason = "a detached thread keeps the deadline effective if closing reacquires the caller-held import lock."
)]
fn close_under_caller_lock() {
    for upgradable in [false, true] {
        let directory = Arc::new(shukuzo_test_utils::directory::scratch());
        let store = open(directory.path(), &[shukuzo_test_support::spec::small_genesis()]);
        seed(&store);
        let (done, closed_rx) = std::sync::mpsc::sync_channel(1);
        let closing = (Arc::clone(&store), Arc::clone(&directory));
        let _ = std::thread::spawn(move || {
            let result = {
                let lock = closing.0.import_lock();
                let (_write, _upgradable) = if upgradable {
                    (None, Some(lock.upgradable_read()))
                } else {
                    (Some(lock.write()), None)
                };
                closing.0.close().map(|closed| assert_eq!(closed, Some(29..=31)))
            };
            drop(done.send(result));
            drop(closing);
        });
        closed_rx
            .recv_timeout(core::time::Duration::from_secs(10))
            .expect("closing did not complete under the caller-held import lock")
            .unwrap();
        closed(&store);
    }
}

#[test]
fn closing_records_files_after_flush() {
    let completed = shukuzo_test_utils::directory::scratch();
    let writer = open(completed.path(), &[shukuzo_test_support::spec::small_genesis()]);
    seed(&writer);
    {
        let _closing = writer.import_lock().upgradable_read();
        writer.close().map(|closed| assert_eq!(closed, Some(29..=31)))
    }
    .unwrap();
    closed(&writer);
    let files = records(&writer);
    assert_eq!(files.len(), 13);
    assert!(files.values().all(|file| {
        writer.core().checked.lock().rows().get(&file.hash()).is_some_and(|row| !row.damaged())
    }));

    let directory = shukuzo_test_utils::directory::scratch();
    let store = open(directory.path(), &[shukuzo_test_support::spec::small_genesis()]);
    seed(&store);
    let before = store.state().unwrap().merkle().unwrap().clone();
    for file in files.values() {
        let _ = fs::copy(completed.path().join(file.name()), directory.path().join(file.name()))
            .unwrap();
    }
    assert!(records(&store).is_empty());
    drop(store);
    let store = open(directory.path(), &[shukuzo_test_support::spec::small_genesis()]);
    unchanged(&store);
    // reason: a range of one segment merges into that segment's own bytes, which this store's
    // catalogue still references as its segment.
    let segments = store
        .core()
        .published
        .load()
        .published
        .catalogue
        .values()
        .filter(|record| matches!(record.record().range, file::Range::Segment(_)))
        .map(|record| record.record().file.hash())
        .collect::<BTreeSet<_>>();
    for file in files.values() {
        assert_eq!(directory.path().join(file.name()).exists(), segments.contains(&file.hash()));
    }
    assert!(
        store
            .core()
            .published
            .load()
            .published
            .catalogue
            .keys()
            .any(|(kind, from)| segment(&store, kind, *from))
    );
    assert_eq!(store.state().unwrap().merkle().unwrap(), &before);
    {
        let _closing = store.import_lock().upgradable_read();
        store.close().map(|closed| assert_eq!(closed, Some(29..=31)))
    }
    .unwrap();
    closed(&store);
    assert_eq!(store.state().unwrap().merkle().unwrap(), &before);
    drop(store);
    closed(&open(directory.path(), &[shukuzo_test_support::spec::small_genesis()]));
}

/// A range's closing synchronizes each file it writes, then their directory once, before its one
/// transaction records them all.
#[test]
fn closing_syncs_its_files_then_their_directory_once() {
    let directory = shukuzo_test_utils::directory::scratch();
    let store = open(directory.path(), &[shukuzo_test_support::spec::small_genesis()]);
    seed(&store);
    let closing = store.closing().lock();
    while store.drain(&closing, None).unwrap() {}
    let writes = &store.core().writes;
    let before = (writes.history_syncs.get(), writes.directory_syncs.get());
    assert_eq!(close::close(&store).unwrap(), Some(file::Range::Changes(29..=31)));
    let files = writes.history_syncs.get() - before.0;
    assert!(files > 1, "the range closes {files} files");
    assert_eq!(
        writes.directory_syncs.get() - before.1,
        1,
        "the range syncs its {files} files, then their directory once"
    );
}

#[test]
fn pending_directory_recovered() {
    let directory = shukuzo_test_utils::directory::scratch();
    let store = open(directory.path(), &[shukuzo_test_support::spec::small_genesis()]);
    seed(&store);
    let before = store.state().unwrap().merkle().unwrap().clone();
    // reason: the seed's small closes leave their emptied `pending` directory.
    assert!(directory.path().join("pending").is_dir());
    fs::write(directory.path().join("pending/file"), b"incomplete output").unwrap();
    drop(store);
    assert!(directory.path().join("pending/file").exists());
    let store = open(directory.path(), &[shukuzo_test_support::spec::small_genesis()]);
    unchanged(&store);
    assert!(!directory.path().join("pending").exists());
    assert_eq!(store.state().unwrap().merkle().unwrap(), &before);
    {
        let _closing = store.import_lock().upgradable_read();
        store.close().map(|closed| assert_eq!(closed, Some(29..=31)))
    }
    .unwrap();
    closed(&store);
}

/// Closing leaves the archive copy and other staged files in `pending` alone.
#[test]
fn closing_keeps_other_pending_files() {
    let directory = shukuzo_test_utils::directory::scratch();
    let store = open(directory.path(), &[shukuzo_test_support::spec::small_genesis()]);
    seed(&store);
    let copy = store.pending().unwrap();
    fs::write(copy.path().join("archive"), b"copy").unwrap();
    let written = tempfile::NamedTempFile::new_in(directory.path().join("pending")).unwrap();
    assert_eq!(store.close().unwrap(), Some(29..=31));
    assert_eq!(fs::read(copy.path().join("archive")).unwrap(), b"copy");
    assert!(written.path().exists());
    drop((copy, written));
    closed(&store);
}

#[test]
fn bootstrap_point_is_due_once_reached() {
    let directory = shukuzo_test_utils::directory::scratch();
    let store = open(directory.path(), &[shukuzo_test_support::spec::small_genesis()]);
    let head = |number: u32| {
        let write = store.core().db.begin_write().unwrap();
        let _ = write
            .open_table(crate::store::METADATA)
            .unwrap()
            .insert(crate::store::SNAPSHOT, 5)
            .unwrap();
        let _ = write.open_table(crate::store::DRAINED).unwrap().insert((), (5, 0)).unwrap();
        let _ = write
            .open_table(crate::block::BLOCKS)
            .unwrap()
            .insert(
                crate::block::Key { number: 5, hash: [0; 32] },
                crate::block::Row { header: &[][..], body: None, proofs: None, revision: 0 },
            )
            .unwrap();
        let _ =
            write.open_table(crate::store::RESUME).unwrap().insert(0, (number, [0; 32])).unwrap();
        write.commit().unwrap();
        close::boundary(&store.core().db.begin_read().unwrap(), store.chain().blocks_per_file())
    };
    assert_eq!(head(4).unwrap(), None);
    assert_eq!(head(5).unwrap(), Some(file::Range::Snapshot(5)));
    // Import continues past a due point, which closing reads at the point itself.
    assert_eq!(head(7).unwrap(), Some(file::Range::Snapshot(5)));
}

#[test]
fn closing_frontier_survives_late_headers_and_an_empty_interval() {
    let directory = shukuzo_test_utils::directory::scratch();
    let store = open(directory.path(), &[shukuzo_test_support::spec::small_genesis()]);
    seed(&store);
    assert_eq!(store.close().unwrap(), Some(29..=31));
    let header = seeded_headers().pop().unwrap();
    let write = store.core().db.begin_write().unwrap();
    crate::block::insert(
        &mut write.open_table(crate::block::BLOCKS).unwrap(),
        &mut write.open_table(crate::block::BODIES).unwrap(),
        &header.hash(),
        &header,
        None,
        [],
        0,
    )
    .unwrap();
    store.commit_flushed(write, store.core().facts()).unwrap();
    let expected = close::HistoryStart { flat: 31, history: 31, bootstrap: false };
    let read = store.core().db.begin_read().unwrap();
    assert!(
        crate::block::at(
            &read.open_table(crate::block::BLOCKS).unwrap(),
            31,
            crate::store::resume(&read).unwrap().committed.map(|head| head.number())
        )
        .unwrap()
        .is_some()
    );
    assert_eq!(close::start(&read, store.chain().blocks_per_file()).unwrap(), Some(expected));
    assert_eq!(close::boundary(&read, store.chain().blocks_per_file()).unwrap(), None);
    drop(read);

    let _ = advance(&store, 63, &[], false);
    let read = store.core().db.begin_read().unwrap();
    // reason: an interval without changes still has its Merkle segment, and no Changes one.
    assert!(segment(&store, &Kind::Chain(file::Chain::Merkle), 32));
    assert!(!read.open_table(crate::store::FILES).unwrap().iter().unwrap().any(|row| {
        let (kind, from) = row.unwrap().0.value();
        kind != Kind::Chain(file::Chain::Merkle) && segment(&store, &kind, from)
    }));
    assert_eq!(close::start(&read, store.chain().blocks_per_file()).unwrap(), Some(expected));
    assert_eq!(
        close::boundary(&read, store.chain().blocks_per_file()).unwrap(),
        Some(file::Range::Changes(32..=63))
    );
}

#[test]
fn closing_frontier_handles_the_last_block_and_refuses_overflow() {
    let directory = shukuzo_test_utils::directory::scratch();
    let store = open(directory.path(), &[shukuzo_test_support::spec::small_genesis()]);
    let write = store.core().db.begin_write().unwrap();
    let _ = write.open_table(crate::store::RESUME).unwrap().insert(0, (u32::MAX, [0; 32])).unwrap();
    let _ = write.open_table(crate::store::DRAINED).unwrap().insert((), (u32::MAX, 0)).unwrap();
    let open = u32::MAX / BLOCKS_PER_FILE + 1;
    crate::store::write_metadata(
        &mut write.open_table(crate::store::METADATA).unwrap(),
        crate::store::OPEN,
        Some(open),
    )
    .unwrap();
    store.commit_flushed(write, store.core().facts()).unwrap();
    let read = store.core().db.begin_read().unwrap();
    assert_eq!(
        close::start(&read, store.chain().blocks_per_file()).unwrap(),
        Some(close::HistoryStart { flat: u32::MAX, history: u32::MAX, bootstrap: false })
    );
    assert_eq!(close::boundary(&read, store.chain().blocks_per_file()).unwrap(), None);
    drop(read);

    let write = store.core().db.begin_write().unwrap();
    crate::store::write_metadata(
        &mut write.open_table(crate::store::METADATA).unwrap(),
        crate::store::OPEN,
        Some(open + 1),
    )
    .unwrap();
    store.commit_flushed(write, store.core().facts()).unwrap();
    let error =
        close::start(&store.core().db.begin_read().unwrap(), store.chain().blocks_per_file())
            .unwrap_err();
    assert!(matches!(error, StoreError::BlockNumberOverflow), "{error:?}");
}

macro_rules! rows {
    ($read:ident, $table:expr) => {
        $read
            .open_table($table)
            .unwrap()
            .iter()
            .unwrap()
            .map(|row| {
                let (key, value) = row.unwrap();
                (key.value().encode(), value.value().encode())
            })
            .collect::<Vec<_>>()
            .encode()
    };
}

#[test]
fn reopen_refuses_drained_above_the_finalized_head() {
    let records = |database: &dyn redb::ReadableDatabase| {
        let read = database.begin_read().unwrap();
        [
            rows!(read, crate::store::DRAINED),
            rows!(read, crate::store::RESUME),
            rows!(read, crate::store::METADATA),
            rows!(read, crate::block::BLOCKS),
            rows!(read, crate::block::BODIES),
            rows!(read, crate::changes::CHANGES),
            rows!(read, crate::store::FILES),
            rows!(read, crate::finality::AUTHORITY_SET),
        ]
    };
    for (with_head, ahead, accepted) in [(false, 5, false), (true, 0, true), (true, 1, false)] {
        let directory = shukuzo_test_utils::directory::scratch();
        let (store, head) = if with_head {
            let chain = Signed::new();
            (
                chain.open(directory.path(), None),
                Some((chain.headers[0].number, chain.headers[0].hash())),
            )
        } else {
            (open(directory.path(), &[shukuzo_test_support::spec::small_genesis()]), None)
        };
        let read = store.core().db.begin_read().unwrap();
        assert_eq!(
            read.open_table(crate::store::RESUME).unwrap().get(0).unwrap().map(|row| {
                let (number, hash) = row.value();
                (number, sp_core::H256::from(hash))
            }),
            head
        );
        drop(read);
        store.close_all().unwrap();
        let drained = match head {
            Some((number, _)) => number + ahead,
            None => ahead,
        };
        let write = store.core().db.begin_write().unwrap();
        let _ = write.open_table(crate::store::DRAINED).unwrap().insert((), (drained, 0)).unwrap();
        store.commit_flushed(write, store.core().facts()).unwrap();
        let before = records(store.core().db.as_ref());
        let chain = store.chain().clone();
        drop(store);
        let reopened = Store::open_existing(
            directory.path(),
            crate::chain::Request::from(chain),
            crate::Resources {
                hasher: crate::SeedableRandomState::fixed(),
                effects: crate::sync::testing::observed,
                budgets: crate::Budgets { cache_bytes: 64 << 20 },
            },
        );
        if accepted {
            let store = reopened.unwrap();
            assert_eq!(store.core().published.load().published.drained(), drained);
            assert_eq!(
                store
                    .core()
                    .published
                    .load()
                    .published
                    .committed
                    .map(|head| (head.number(), head.hash())),
                head
            );
            assert_eq!(records(store.core().db.as_ref()), before);
            drop(store);
        } else {
            let Err(error) = reopened else { panic!("an inconsistent frontier reopened") };
            assert_eq!(error.kind(), crate::ErrorKind::Damaged);
            assert!(matches!(error, StoreError::RecordMismatch), "{error:?}");
        }
        let database = redb::Database::open(directory.path().join("store.redb")).unwrap();
        assert_eq!(records(&database), before);
    }
}

#[test]
fn closing_refuses_ranges_and_io() {
    let directory = shukuzo_test_utils::directory::scratch();
    let store = open(directory.path(), &[shukuzo_test_support::spec::small_genesis()]);
    seed(&store);
    // reason: the seed's small closes leave their emptied `pending` directory.
    fs::remove_dir(directory.path().join("pending")).unwrap();
    fs::write(directory.path().join("pending"), b"not a directory").unwrap();
    assert!(
        matches!({ let _closing = store.import_lock().upgradable_read(); store.close() }, Err(ref error) if error.kind() == crate::ErrorKind::Backend && caused_by::<std::io::Error>(error))
    );
    unchanged(&store);
}

/// Commits blocks through `end` with `changes` to `a`, returning their headers.
fn advance(
    store: &Store,
    end: u32,
    changes: &[(u32, Option<&[u8]>)],
    reverse: bool,
) -> Vec<Header> {
    advance_with(store, end, changes, reverse, &|_| Vec::new())
}

/// [`advance`] whose states also hold the rows `extra` gives at each block, which the caller's
/// segments write.
fn advance_with(
    store: &Store,
    end: u32,
    changes: &[(u32, Option<&[u8]>)],
    reverse: bool,
    extra: &dyn Fn(u32) -> Vec<RawRow>,
) -> Vec<Header> {
    let committed = |number: u32, value: Option<&[u8]>| {
        let mut rows = values(number, value);
        rows.extend(extra(number));
        rows
    };
    let state = store.state().unwrap();
    let mut value = state.storage(b"a").unwrap();
    drop(state);
    let transaction = store.core().db.begin_write().unwrap();
    let (previous, hash) =
        transaction.open_table(crate::store::RESUME).unwrap().get(0).unwrap().unwrap().value();
    let mut parent = sp_core::H256::from(hash);
    let body = vec![OpaqueExtrinsic::from_bytes(&vec![42_u8].encode()).unwrap()];
    let mut headers = Vec::new();
    for number in previous + 1..=end {
        if let Some((_, changed)) = changes.iter().find(|(changed, _)| *changed == number) {
            value = changed.map(<[u8]>::to_vec);
        }
        let header = Header {
            number,
            parent_hash: parent,
            state_root: merkle(&committed(number, value.as_deref())).root(),
            extrinsics_root: BlakeTwo256::ordered_trie_root(
                body.iter().map(Encode::encode).collect(),
                StateVersion::V0,
            ),
            digest: Default::default(),
        };
        parent = header.hash();
        crate::block::insert(
            &mut transaction.open_table(crate::block::BLOCKS).unwrap(),
            &mut transaction.open_table(crate::block::BODIES).unwrap(),
            &parent,
            &header,
            Some(&(StateVersion::V0, &body.encode())),
            [],
            0,
        )
        .unwrap();
        headers.push(header);
    }
    store.commit_flushed(transaction, store.core().facts()).unwrap();
    let mut rows = Vec::new();
    for &(number, value) in changes {
        for key in [KeyRef::Storage { child: None, key: b"a" }, KeyRef::Merkle(b"a")] {
            rows.push(change(key, number, value.map(StorageBytes::inline)).unwrap());
        }
    }
    if reverse {
        rows.reverse();
    }
    segments(store, rows, Some(end)).unwrap();
    install_drained(store, end, &committed(end, value.as_deref()), headers.last().unwrap());
    headers
}
fn snapshot_rows(store: &Store, entry: &Entry) -> Vec<(u32, i64)> {
    records(store)
        .into_iter()
        .filter_map(|((kind, from), file)| {
            (kind == Kind::Storage(file::Storage::Snapshot(entry.clone()))).then(|| {
                (
                    from,
                    selected_native(
                        &fs::read(store.core().directory.join(file.name())).unwrap(),
                        Some((&kind, from)),
                    )
                    .2
                    .len() as i64,
                )
            })
        })
        .collect()
}

#[test]
fn snapshot_trigger_is_deterministic() {
    let directories =
        [shukuzo_test_utils::directory::scratch(), shukuzo_test_utils::directory::scratch()];
    let stores = directories
        .each_ref()
        .map(|directory| open(directory.path(), &[shukuzo_test_support::spec::small_genesis()]));
    let entry = Entry::Main(Entry::of(b"a").into_owned());
    let absent = Entry::Main(Entry::of(b"absent").into_owned());
    for (index, store) in stores.iter().enumerate() {
        seed(store);
        assert!(
            store
                .state()
                .unwrap()
                .merkle()
                .unwrap()
                .elements()
                .iter()
                .any(|element| element.key() == b"b")
        );
        {
            let _closing = store.import_lock().upgradable_read();
            store.close().map(|closed| assert_eq!(closed, Some(29..=31)))
        }
        .unwrap();
        assert_eq!(snapshot_rows(store, &entry), [(31, 1)]);
        let _ = advance(store, 63, &[(32, Some(b"x")), (63, Some(b"y"))], index == 1);
        {
            let _closing = store.import_lock().upgradable_read();
            store.close().map(|closed| assert_eq!(closed, Some(32..=63)))
        }
        .unwrap();
        let _ = advance(store, 95, &[(64, Some(b"z")), (95, Some(b"q"))], index == 1);
        {
            let _closing = store.import_lock().upgradable_read();
            store.close().map(|closed| assert_eq!(closed, Some(64..=95)))
        }
        .unwrap();
        assert_eq!(snapshot_rows(store, &entry), [(31, 1)]);
        let _ = advance(store, 127, &[(127, Some(b"fifth"))], index == 1);
        {
            let _closing = store.import_lock().upgradable_read();
            store.close().map(|closed| assert_eq!(closed, Some(96..=127)))
        }
        .unwrap();
        assert_eq!(snapshot_rows(store, &entry), [(31, 1), (127, 1)]);
        let _ = advance(store, 159, &[(132, None)], index == 1);
        {
            let _closing = store.import_lock().upgradable_read();
            store.close().map(|closed| assert_eq!(closed, Some(128..=159)))
        }
        .unwrap();
        assert_eq!(snapshot_rows(store, &entry), [(31, 1), (127, 1), (159, 0)]);
        let _ = advance(store, 191, &[], index == 1);
        {
            let _closing = store.import_lock().upgradable_read();
            store.close().map(|closed| assert_eq!(closed, Some(160..=191)))
        }
        .unwrap();
        assert_eq!(snapshot_rows(store, &entry), [(31, 1), (127, 1), (159, 0)]);
        assert_eq!(snapshot_rows(store, &absent), []);
        assert_eq!(snapshot_rows(store, &Entry::Extrinsics), []);
    }
    let left = records(&stores[0]);
    let right = records(&stores[1]);
    assert_eq!(left.keys().collect::<Vec<_>>(), right.keys().collect::<Vec<_>>());
    for (key, file) in left {
        let read =
            |store: &Store, file: File| fs::read(store.core().directory.join(file.name())).unwrap();
        assert_eq!(read(&stores[0], file), read(&stores[1], right[&key]), "{key:?}");
    }
}

#[test]
#[expect(
    clippy::disallowed_methods,
    reason = "the test owns the threads that race a reader against the operation under test."
)]
fn closing_keeps_head_readers() {
    let directory = shukuzo_test_utils::directory::scratch();
    let store = open(directory.path(), &[shukuzo_test_support::spec::small_genesis()]);
    seed(&store);
    let read = store.state().unwrap();
    let before = read.merkle().unwrap().clone();
    std::thread::scope(|scope| {
        let (entered_tx, entered_rx) = std::sync::mpsc::sync_channel(1);
        let (proceed_tx, proceed_rx) = std::sync::mpsc::sync_channel::<()>(1);
        let store = &store;
        let closing = scope.spawn(move || {
            let _closing = store.import_lock().upgradable_read();
            entered_tx.send(()).unwrap();
            proceed_rx.recv().unwrap();
            store.close().map(|closed| assert_eq!(closed, Some(29..=31)))
        });
        entered_rx.recv().unwrap();
        drop(store.import_lock().try_read().expect("closing imports readers"));
        proceed_tx.send(()).unwrap();
        closing.join().unwrap().unwrap();
    });
    assert!(!records(&store).is_empty());
    assert_eq!(read.storage(b"a").unwrap(), Some(31_u32.to_le_bytes().to_vec()));
    assert_eq!(read.storage(b"d").unwrap(), None);
    assert_eq!(read.merkle().unwrap(), &before);
    drop(read);
    assert_eq!(store.state().unwrap().merkle().unwrap(), &before);
    assert!(store.core().published.load().published.generations.is_empty());
    let _ = advance(&store, 32, &[(32, Some(b"later"))], false);
    let later = store.state().unwrap().merkle().unwrap().clone();
    assert!(matches!(
        {
            let _closing = store.import_lock().upgradable_read();
            store.close()
        },
        Ok(None)
    ));
    assert_eq!(store.state().unwrap().merkle().unwrap(), &later);
    assert_eq!(store.state().unwrap().storage(b"a").unwrap(), Some(b"later".to_vec()));
    // The drain leaves the flat rows at the closed range, which the close applied.
    let stated = store.core().state.begin_read().unwrap();
    let fact = |key: &[u8]| {
        crate::state::flat::tests::fact(&stated, crate::state::flat::MAIN, key).unwrap().value
    };
    assert_eq!(fact(b"a"), Some(StorageBytes::inline(31_u32.to_le_bytes().to_vec())));
    // A deleted key keeps its grave, naming its deletion.
    assert_eq!(fact(b"d"), None);
    let child = ChildInfo::new_default(b"child").prefixed_storage_key();
    assert_eq!(
        crate::state::flat::tests::fact(
            &stated,
            crate::state::flat::CHILDREN,
            (child.as_slice(), b"c".as_slice())
        )
        .unwrap()
        .value,
        Some(StorageBytes::inline(b"child".to_vec()))
    );
    let current = store.core().db.begin_read().unwrap();
    assert_eq!(current.open_table(crate::block::BLOCKS).unwrap().len().unwrap(), 1);
    assert_eq!(store.state().unwrap().storage(b"a").unwrap(), Some(b"later".to_vec()));
    let drained = &store.core().published.load().published.drained_merkle;
    let at = drained.position(b"a").unwrap();
    assert_eq!(drained.elements()[at].value(), StorageBytes::inline(b"later".as_slice()));
    assert_eq!(
        current.open_table(crate::store::RESUME).unwrap().get(0).unwrap().unwrap().value(),
        (
            32,
            crate::finality::header(
                &store,
                crate::finality::HeaderTables {
                    blocks: &current.open_table(crate::block::BLOCKS).unwrap(),
                    published: &store.core().published.load_full().published
                },
                32,
                crate::store::resume(&current).unwrap().committed.map(|head| head.number())
            )
            .unwrap()
            .unwrap()
            .header
            .hash()
            .0,
        )
    );
    let file = records(&store)
        [&(Kind::Storage(file::Storage::Snapshot(Entry::Main(Entry::of(b"a").into_owned()))), 31)];
    let kind = Kind::Storage(file::Storage::Snapshot(Entry::Main(Entry::of(b"a").into_owned())));
    let rows = selected_native(
        &fs::read(store.core().directory.join(file.name())).unwrap(),
        Some((&kind, 31)),
    )
    .2;
    assert_eq!(rows.len(), 1);
    assert_eq!(&rows[0].payload()[5..], 31_u32.to_le_bytes());
}

#[test]
fn merkle_replacement_preserves_one_block_predecessor() {
    let directory = shukuzo_test_utils::directory::scratch();
    let values = [b"old".as_slice(), b"one", b"two"];
    let code = crate::chain::tests::chain(&[shukuzo_test_support::spec::small_genesis()])
        .code()
        .blob()
        .to_vec();
    let state_rows = |value: &[u8]| {
        vec![
            RawRow {
                key: well_known_keys::CODE.to_vec(),
                value: StorageBytes::hashed(code.clone()),
            },
            RawRow { key: b"a".to_vec(), value: StorageBytes::inline(value.to_vec()) },
        ]
    };
    let merkle_rows = |from: usize, to: usize| {
        let mut rows = Vec::new();
        for (index, value) in values.iter().enumerate().take(to + 1).skip(from) {
            for element in merkle(&state_rows(value)).elements() {
                rows.push(
                    file::raw::storage(
                        element.key(),
                        30 + index as u32,
                        Some(element.value()),
                        file::READ_BYTES,
                    )
                    .unwrap(),
                );
            }
        }
        rows.sort_unstable_by(|left, right| {
            (left.key(), left.block).cmp(&(right.key(), right.block))
        });
        rows
    };
    let mut headers = Vec::<Header>::new();
    for (index, value) in values.iter().enumerate() {
        headers.push(Header {
            number: 30 + index as u32,
            #[expect(
                clippy::disallowed_methods,
                reason = "the first test header has no predecessor; later headers link to the previous header"
            )]
            parent_hash: headers.last().map_or(sp_core::H256::zero(), Header::hash),
            state_root: merkle(&state_rows(value)).root(),
            extrinsics_root: BlakeTwo256::ordered_trie_root(Vec::new(), StateVersion::V1),
            digest: shukuzo_test_support::history::digest(u64::from(30 + index as u32)),
        });
    }
    let forks: Vec<_> = headers
        .iter()
        .enumerate()
        .map(|(index, header)| {
            shukuzo_test_support::spec::fork(index as u64, (header.hash(), header.number))
        })
        .collect();
    let store = crate::store::tests::open(directory.path(), &forks);
    let mut authority = store.chain().authority_set();
    let finalized = authority.advance(&headers[..1], None).unwrap().unwrap();
    {
        let _import = store.import_lock().write();
        let _ = store
            .bootstrap(
                state_rows(values[0]).into_iter().map(
                    |RawRow { key, value: StorageBytes { hashed, bytes: value } }| {
                        Ok(crate::Row {
                            child: None,
                            key,
                            value: StorageBytes { hashed, bytes: value },
                        })
                    },
                ),
                finalized.header(),
                None,
            )
            .unwrap();
    }
    {
        let _closing = store.import_lock().upgradable_read();
        assert_eq!(store.close().unwrap(), Some(30..=30));
    }
    let kind = Kind::Chain(file::Chain::Merkle);
    for index in 1..3 {
        let finalized = authority.advance(&headers[index..=index], None).unwrap().unwrap();
        {
            let _import = store.import_lock().write();
            store
                .commit(
                    crate::Materialized::received(
                        &store.state().unwrap(),
                        headers[index].clone(),
                        vec![(b"a".to_vec(), Some(values[index].to_vec()))],
                        Vec::new(),
                    )
                    .unwrap(),
                    shukuzo_test_support::history::empty_body(),
                    finalized.justification(),
                )
                .unwrap();
        }
        if index == 1 {
            let _closing = store.import_lock().upgradable_read();
            assert_eq!(store.close().unwrap(), Some(31..=31));
            let record =
                native_record(&store, &kind, file::Range::Changes(31..=31), merkle_rows(0, 1));
            let mut removed = close::removed(store.core(), &kind, 31..=31).unwrap();
            let write = store.core().db.begin_write().unwrap();
            let mut files = crate::store::tests::advance(&write, crate::store::FILES).unwrap();
            assert!(removed.matches(&files).unwrap());
            let mut publication = store.core().facts();
            close::replace(
                store.core(),
                &mut files,
                &mut publication,
                &kind,
                &record,
                &mut removed,
            )
            .unwrap();
            drop(files);
            store.commit_flushed(write, publication).unwrap();
            removed.retire();
        }
    }
    let published = store.core().published.load_full();
    let read = &published.read;
    let files = read.open_table(crate::store::FILES).unwrap();
    assert_eq!(
        files.get((kind.clone(), 30)).unwrap().unwrap().value().range,
        file::Range::Snapshot(30)
    );
    let predecessor = files.get((kind.clone(), 31)).unwrap().unwrap().value();
    assert_eq!(predecessor.range, file::Range::Changes(31..=31));
    drop((files, published));

    let record = native_record(&store, &kind, file::Range::Changes(32..=63), merkle_rows(1, 2));
    let mut removed = close::removed(store.core(), &kind, 32..=63).unwrap();
    assert!(removed.rows.is_empty());
    let write = store.core().db.begin_write().unwrap();
    let mut files = crate::store::tests::advance(&write, crate::store::FILES).unwrap();
    assert!(removed.matches(&files).unwrap());
    let mut publication = store.core().facts();
    close::replace(store.core(), &mut files, &mut publication, &kind, &record, &mut removed)
        .unwrap();
    drop(files);
    store.commit_flushed(write, publication).unwrap();
    removed.retire();
    crate::prune::retired(&store, &store.core().files.write()).unwrap();
    assert!(store.core().directory.join(predecessor.file.name()).exists());

    let snapshot = native_record(&store, &kind, file::Range::Snapshot(31), merkle_rows(1, 1));
    let snapshot_file = snapshot.file;
    let mut removed = close::removed(store.core(), &kind, 31..=31).unwrap();
    let write = store.core().db.begin_write().unwrap();
    let mut files = crate::store::tests::advance(&write, crate::store::FILES).unwrap();
    assert!(removed.matches(&files).unwrap());
    let mut publication = store.core().facts();
    close::replace(store.core(), &mut files, &mut publication, &kind, &snapshot, &mut removed)
        .unwrap();
    drop(files);
    store.commit_flushed(write, publication).unwrap();
    removed.retire();
    drop(store);

    let store = crate::store::tests::open(directory.path(), &forks);
    let published = store.core().published.load_full();
    assert_eq!(
        published.published.catalogue.get(&(kind.clone(), 31)).unwrap().record().file,
        snapshot_file
    );
    assert_eq!(published.published.catalogue.get(&(kind, 32)).unwrap().record().file, record.file);
    let (recovered, _charge) = crate::state::kept::merkle(
        &crate::state::kept::Publication::new(store.core(), Arc::clone(&published)),
        30,
        None,
        &store.chain().genesis_hash(),
    )
    .unwrap();
    assert_eq!(recovered.root(), headers[0].state_root);
    assert_eq!(recovered, merkle(&state_rows(values[0])));
}

/// Records the replacement file and database syncs under the same closing slot.
pub(crate) fn observe_closing(
    store: &Arc<Store>,
    flushed: &Arc<parking_lot::Mutex<(bool, bool)>>,
) -> crate::sync::testing::Observing {
    let writer = Arc::clone(store);
    let seen = Arc::clone(flushed);
    let database = store.core().directory.join("store.redb");
    let pending = store.core().directory.join("pending");
    crate::sync::testing::observe(
        &store.core().directory,
        Arc::new(move |_, path, _| {
            if path.starts_with(&pending) {
                assert!(writer.closing().is_locked(), "closing protects proof preparation");
                seen.lock().0 = true;
            }
            if path == database {
                assert!(writer.closing().is_locked(), "closing protects the proof commit");
                seen.lock().1 = true;
            }
        }),
    )
}

/// Closing and the late proof's replacement each hold the closing slot through publication.
/// A capture from before them keeps its original bodies and omits the new proof.
#[test]
fn late_justification_waits_for_closing_without_changing_captured_facts() {
    let directory = shukuzo_test_utils::directory::scratch();
    let chain = Signed::bootstrapped(vec![(
        None,
        vec![(well_known_keys::CODE.to_vec(), Some(crate::import::tests::kept::runtime(false)))],
    )]);
    let store = chain.open(directory.path(), None);
    let point =
        shukuzo_test_support::history::child(&chain.headers[0], chain.headers[0].state_root);
    crate::store::tests::import(&store, &point, Vec::new(), Vec::new(), NewBlockState::Best)
        .unwrap();
    tests::finalize(&store, &[&point], chain.justify(&point), Vec::new()).unwrap();
    assert_eq!(store.close().unwrap(), Some(point.number..=point.number));
    let mut encoded =
        Preamble::<MultiAddress<sp_core::crypto::AccountId32, u32>, [u8; 64], ()>::Signed(
            MultiAddress::Id(sp_core::crypto::AccountId32::new([3; 32])),
            [7; 64],
            (),
        )
        .encode();
    encoded.extend((0_u8, 5_u32).encode());
    let body = vec![OpaqueExtrinsic::from_bytes(&encoded.encode()).unwrap()];
    let (header, changes) = chain.child(&store, &point, (b"late", vec![1]), &body);
    crate::store::tests::import(&store, &header, changes, body.clone(), NewBlockState::Best)
        .unwrap();
    let (successor, changes) = chain.child(&store, &header, (b"late", vec![2]), &[]);
    crate::store::tests::import(&store, &successor, changes, Vec::new(), NewBlockState::Best)
        .unwrap();
    tests::finalize(&store, &[&header, &successor], chain.justify(&successor), Vec::new()).unwrap();
    let key = crate::block::Key { number: header.number, hash: header.hash().0 };
    let head = store.finalized(None).unwrap().unwrap();
    let before = store.blocks(&head, header.number..=header.number, None).unwrap();

    let before_bodies =
        before.bodies(before.blocks(), &mut shukuzo_core::memory::Charge::default()).unwrap();
    assert!(
        before
            .headers(
                before.blocks(),
                crate::import::Direction::Forward,
                crate::import::HeaderProof::Held,
                None
            )
            .next()
            .unwrap()
            .unwrap()
            .0
            .proof
            .is_none()
    );
    let proof = chain.justify(&header);
    let _ = sc_consensus_grandpa::GrandpaJustification::<shukuzo_core::block::Block>::decode_and_verify_finalizes(
        &proof,
        (header.hash(), header.number),
        0,
        &finality_grandpa::voter_set::VoterSet::new([(chain.key.public().into(), 1)]).unwrap(),
    )
    .unwrap();
    let flushed = Arc::new(parking_lot::Mutex::new((false, false)));
    let observing = observe_closing(&store, &flushed);
    assert_eq!(store.close().unwrap(), Some(header.number..=header.number));
    assert_eq!(core::mem::take(&mut *flushed.lock()), (true, true));
    assert!(
        store
            .core()
            .db
            .begin_read()
            .unwrap()
            .open_table(crate::block::BLOCKS)
            .unwrap()
            .get(key)
            .unwrap()
            .is_none()
    );
    let revision = store.core().published.load().published.appended;
    sc_client_api::backend::Backend::append_justification(
        store.as_ref(),
        header.hash(),
        (sp_consensus_grandpa::GRANDPA_ENGINE_ID, proof.clone()),
    )
    .unwrap();
    assert_eq!(*flushed.lock(), (true, true));
    assert_eq!(store.core().published.load().published.appended, revision + 1);
    drop(observing);
    assert_eq!(
        before.bodies(before.blocks(), &mut shukuzo_core::memory::Charge::default()).unwrap(),
        before_bodies
    );
    assert!(
        before
            .headers(
                before.blocks(),
                crate::import::Direction::Forward,
                crate::import::HeaderProof::Held,
                None
            )
            .next()
            .unwrap()
            .unwrap()
            .0
            .proof
            .is_none()
    );
    let after = store.blocks(&head, header.number..=header.number, None).unwrap();
    assert_eq!(
        after
            .bodies(after.blocks(), &mut shukuzo_core::memory::Charge::default())
            .unwrap()
            .get(&header.number),
        Some(&body.iter().map(Encode::encode).collect::<Vec<_>>())
    );
    assert_eq!(
        after
            .headers(
                after.blocks(),
                crate::import::Direction::Forward,
                crate::import::HeaderProof::Held,
                None
            )
            .next()
            .unwrap()
            .unwrap()
            .0
            .proof,
        Some(proof.clone())
    );
    let index = Entry::Index(scale_info::Path {
        segments: vec!["sp_core".into(), "crypto".into(), "AccountId32".into()],
    });
    let index = crate::import::Occurrence::Signers.entry(&index).unwrap();
    let kind = Kind::Storage(file::Storage::Changes(index));
    let from = store
        .core()
        .published
        .load()
        .published
        .catalogue
        .iter()
        .find_map(|((held, from), record)| {
            if *held == kind && record.record().range.blocks().contains(&header.number) {
                Some(*from)
            } else {
                None
            }
        })
        .expect("published signer index changes");
    let stored = store.changes(&kind, from).unwrap();
    let signer = vec![3_u8; 32].encode();
    let row = stored
        .point(&signer, header.number, file::READ_BYTES)
        .unwrap()
        .expect("persisted signer index row");
    assert_eq!((row.key(), row.block), (signer.as_slice(), from.max(header.number & !31)));
    let item = [u8::try_from(header.number & 31).unwrap(), 0];
    assert_eq!(file::storage(row.payload()).unwrap(), Some(StorageBytes::inline(&item[..])));
}

#[test]
fn gap_body_closing_preserves_pending_bootstrap_snapshot() {
    let directory = shukuzo_test_utils::directory::scratch();
    let mut chain = Signed::bootstrapped(vec![(
        None,
        vec![(well_known_keys::CODE.to_vec(), Some(crate::import::tests::kept::runtime(false)))],
    )]);
    chain.headers[0].number = BLOCKS_PER_FILE - 2;
    let header =
        shukuzo_test_support::history::child(&chain.headers[0], chain.headers[0].state_root);
    let store =
        crate::testing::open(directory.path(), chain.chain(), None, crate::sync::testing::observed);
    let mut authorities = store.authority_set().clone();
    let _ = authorities.advance(&chain.headers, None).unwrap().unwrap();
    let finalized = authorities
        .advance(core::slice::from_ref(&header), Some(&chain.justify(&header)))
        .unwrap()
        .unwrap();
    {
        let _import = store.import_lock().write();
        let _ = store
            .import_state(
                crate::genesis::rows(chain.storage(), StateVersion::V1).map(Ok),
                crate::store::StateImport {
                    finalized: &finalized,
                    authorities,
                    recorder: crate::store::Recorder::Store,
                    kept: &[],
                    enacted: [],
                    aux: &[],
                    body: Some(&shukuzo_test_support::history::empty_body()),
                },
            )
            .unwrap();
    }
    assert!(
        close::start(&store.core().db.begin_read().unwrap(), store.chain().blocks_per_file())
            .unwrap()
            .unwrap()
            .bootstrap
    );
    assert!(crate::testing::close_gap_blocks(&store, header.number..=header.number).unwrap());
    assert!(
        close::start(&store.core().db.begin_read().unwrap(), store.chain().blocks_per_file())
            .unwrap()
            .unwrap()
            .bootstrap,
        "body retirement removed the live bootstrap origin"
    );
    assert_eq!(store.close().unwrap(), Some(header.number..=header.number));
    let files = store.files(None, header.number, header.number + 1).unwrap();
    assert!(files.iter().any(|crate::testing::KeptFile { kind, from, file: _ }| *kind
        == Kind::Storage(file::Storage::Snapshot(Entry::Main(
            Entry::of(well_known_keys::CODE).into_owned()
        )))
        && *from == header.number));
}

/// Every entry shares its kind's physical file, while its writes remain readable after reopening.
#[test]
fn head_closing_packs_entries_by_kind() {
    let directory = shukuzo_test_utils::directory::scratch();
    let store = open(directory.path(), &[]);
    seed(&store);
    {
        let _import = store.import_lock().upgradable_read();
        assert_eq!(store.close().unwrap(), Some(29..=31));
    }
    let write = store.core().db.begin_write().unwrap();
    let _ = write
        .open_table(crate::store::METADATA)
        .unwrap()
        .insert(crate::store::COMPLETE, 28)
        .unwrap();
    store.commit_flushed(write, store.core().facts()).unwrap();
    let entries = 64;
    let keys =
        (0..entries).map(|entry| format!("entry{entry:02}").into_bytes()).collect::<Vec<_>>();
    // Key `member` is deleted at every block `b` with (b + member) % 7 == 0 and holds `b` at every
    // other.
    let expected = |member: u32, block: u32| {
        if block >= BLOCKS_PER_FILE && !(block + member).is_multiple_of(7) {
            Some(block.to_le_bytes().to_vec())
        } else {
            None
        }
    };
    let end = 2 * BLOCKS_PER_FILE - 1;
    let blocks = (BLOCKS_PER_FILE..=end).collect::<Vec<_>>();
    for blocks in blocks.chunks(256) {
        let mut rows = Vec::new();
        for &number in blocks {
            for (member, key) in (0..).zip(&keys) {
                let value = expected(member, number);
                // reason: a drained write changes the key's Merkle value too.
                for key in [KeyRef::Storage { child: None, key }, KeyRef::Merkle(key)] {
                    rows.push(
                        change(key, number, value.as_deref().map(StorageBytes::inline)).unwrap(),
                    );
                }
            }
        }
        segment_rows(&store, rows).unwrap();
    }
    // reason: the rows' segments cover the range, so the headers' advance adds none; its states
    // hold the entries the segments write.
    let headers = advance_with(&store, end, &[], false, &|number| {
        (0..)
            .zip(&keys)
            .filter_map(|(member, key)| {
                expected(member, number)
                    .map(|value| RawRow { key: key.clone(), value: StorageBytes::inline(value) })
            })
            .collect()
    });
    let mut authorities = store.authority_set();
    let _ = authorities
        .follow(headers.last().unwrap(), None, authorities.set_id(), authorities.voters().set())
        .unwrap();
    let write = store.core().db.begin_write().unwrap();
    authorities.write(&write, crate::store::Recorder::Client).unwrap();
    store.commit_flushed(write, store.core().facts()).unwrap();
    store.replace_authorities(authorities);
    let points = |store: &Store| {
        for member in [0, 1, 31, keys.len() as u32 - 1] {
            let deleted = BLOCKS_PER_FILE + (7 - (BLOCKS_PER_FILE + member) % 7) % 7;
            for block in [
                BLOCKS_PER_FILE - 1,
                BLOCKS_PER_FILE,
                deleted,
                deleted + 1,
                store.chain().blocks_per_file() + 8,
                // reason: the head reads the test store's flat state, which keeps only `a`.
                end - 1,
            ] {
                let key = &keys[member as usize];
                let found = crate::state::kept::value(
                    &crate::state::kept::Publication::current(store.core()),
                    &store.chain().genesis_hash(),
                    block,
                    &crate::state::kept::Target { child: None, key },
                    &mut shukuzo_core::memory::Charge::default(),
                    &mut |found| Ok(found.map(|value| value.bytes.into_owned())),
                )
                .unwrap();
                assert_eq!(found, expected(member, block), "key {member} at {block}");
            }
        }
    };
    points(&store);
    {
        let _import = store.import_lock().upgradable_read();
        let closing = store.closing().lock();
        while store.drain(&closing, None).unwrap() {}
        assert_eq!(
            close::close(&store).unwrap(),
            Some(file::Range::Changes(BLOCKS_PER_FILE..=end))
        );
    }
    {
        let read = store.core().db.begin_read().unwrap();
        let files = read.open_table(crate::store::FILES).unwrap();
        let mut physical = BTreeSet::new();
        for key in &keys {
            let entry = Entry::Main(Entry::of(key).into_owned());
            let record = files
                .get((Kind::Storage(file::Storage::Changes(entry.clone())), BLOCKS_PER_FILE))
                .unwrap()
                .unwrap()
                .value();
            let _ = physical.insert(record.file.hash());
            // A deletion is a logical write.
            assert_eq!(
                record.writes.iter().collect::<Vec<_>>(),
                [&(entry, u64::from(BLOCKS_PER_FILE))]
            );
        }
        assert_eq!(physical.len(), 1, "entries share one Changes file");
        let bytes = files
            .iter()
            .unwrap()
            .map(|row| {
                let (_, record) = row.unwrap();
                let file = record.value().file;
                (file.hash(), file.bytes())
            })
            .collect::<BTreeMap<_, _>>()
            .values()
            .sum::<u64>();
        assert_eq!(
            store.bytes().unwrap(),
            fs::metadata(store.core().directory.join("store.redb")).unwrap().len() + bytes,
            "physical files count once across catalogue aliases"
        );
    }
    points(&store);
    let chain = Arc::clone(store.chain());
    drop(store);
    let store = Store::open_existing(
        directory.path(),
        crate::chain::Request::from(chain),
        crate::Resources {
            hasher: crate::SeedableRandomState::fixed(),
            effects: crate::sync::testing::observed,
            budgets: crate::Budgets { cache_bytes: 64 << 20 },
        },
    )
    .unwrap();
    // The reopened rows naming the one Changes file share one record holding each row's writes.
    let published = store.core().published.load_full();
    let catalogue = &published.published.catalogue;
    let rows = keys
        .iter()
        .map(|key| {
            let entry = Entry::Main(Entry::of(key).into_owned());
            (Kind::Storage(file::Storage::Changes(entry.clone())), entry)
        })
        .collect::<Vec<_>>();
    let shared = catalogue.get(&(rows[0].0.clone(), BLOCKS_PER_FILE)).unwrap().record();
    assert_eq!(shared.writes.iter().count(), keys.len());
    for (kind, entry) in rows {
        let record = catalogue.get(&(kind, BLOCKS_PER_FILE)).unwrap().record();
        assert!(core::ptr::eq(record, shared));
        assert!(
            shared.writes.iter().any(|row| *row == (entry.clone(), u64::from(BLOCKS_PER_FILE)))
        );
    }
    drop(published);
    points(&store);
}

/// Imports blocks over `chain` from its first history point through `ranges` file ranges
/// and one block on, each writing `System.Number`, from block N + 4 the `System.EventCount` the
/// first history point lacks, and every N / 4 blocks [`account`], and finalizes them as GRANDPA
/// justifies every N / 8 blocks. The closing thread closes only at every other justification, after
/// finality's next commit has frozen generations past the end of the range awaiting closing.
/// `closed` sees the store after each closing, before pruning. The first history point and
/// every closed block's header, in order.
fn close_behind_finality<F: Fn(u32) -> Vec<(Vec<u8>, Option<Vec<u8>>)>>(
    chain: &Signed,
    store: &Store,
    ranges: u32,
    written: F,
    closed: impl FnMut(&Store, RangeInclusive<u32>),
) -> (u32, Vec<Header>) {
    let period = store.chain().blocks_per_file() / 8;
    close_behind_finality_every(
        chain,
        store,
        ranges,
        period,
        |block| (written(block), Vec::new()),
        closed,
    )
}

/// [`close_behind_finality`] finalizing every `period` blocks, each block also writing the child
/// trie changes `written` returns.
fn close_behind_finality_every<
    F: Fn(u32) -> (sp_state_machine::StorageCollection, sp_state_machine::ChildStorageCollection),
>(
    chain: &Signed,
    store: &Store,
    ranges: u32,
    period: u32,
    written: F,
    mut closed: impl FnMut(&Store, RangeInclusive<u32>),
) -> (u32, Vec<Header>) {
    let mut close = |store: &Store| {
        while let Some(blocks) = store.close().unwrap() {
            closed(store, blocks);
            let _ = store.prune().unwrap();
        }
    };
    let per_file = store.chain().blocks_per_file();
    assert!(per_file.is_multiple_of(period) || period.is_multiple_of(per_file));
    close(store);
    let first = chain.headers[0].number + 1;
    let mut parent = chain.headers[0].clone();
    let mut headers = Vec::new();
    let mut held = Vec::new();
    while parent.number < ranges * per_file {
        let block = parent.number + 1;
        let mut changes = vec![(system(b"Number"), Some(block.encode()))];
        if block >= per_file + 4 {
            changes.push((system(b"EventCount"), Some((block % 5 + 1).encode())));
        }
        if block.is_multiple_of(per_file / 4) {
            changes.push((account(), Some(block.encode())));
        }
        let (main, children) = written(block);
        changes.extend(main);
        let state = sc_client_api::backend::Backend::state_at(
            store,
            parent.hash(),
            sc_client_api::backend::TrieCacheContext::Untrusted,
        )
        .unwrap();
        let namespaces: Vec<_> =
            children.iter().map(|(key, _)| ChildInfo::new_default(key)).collect();
        let header = Header {
            number: block,
            parent_hash: parent.hash(),
            state_root: state
                .full_storage_root(
                    changes.iter().map(|(key, value)| (key.as_slice(), value.as_deref())),
                    namespaces.iter().zip(&children).map(|(child, (_, rows))| {
                        (child, rows.iter().map(|(key, value)| (key.as_slice(), value.as_deref())))
                    }),
                    StateVersion::V1,
                )
                .0,
            extrinsics_root: BlakeTwo256::ordered_trie_root(Vec::new(), StateVersion::V0),
            digest: shukuzo_test_support::history::digest(u64::from(block)),
        };
        drop(state);
        let mut operation = store.begin_operation().unwrap();
        store.begin_state_operation(&mut operation, header.parent_hash).unwrap();
        crate::store::tests::update_storage(&mut operation, changes, children, StateVersion::V1)
            .unwrap();
        operation
            .set_block_data(header.clone(), Some(Vec::new()), None, None, NewBlockState::Best)
            .unwrap();
        store.commit_operation(operation).unwrap();
        held.push(header.clone());
        if block.is_multiple_of(period) {
            let route: Vec<_> = held.iter().collect();
            tests::finalize(store, &route, chain.justify(&header), Vec::new()).unwrap();
            headers.append(&mut held);
            if store.boundary().unwrap() == Some(first..=first) {
                close(store);
            }
            // reason: the closing thread closes while finality waits for room; a step longer than
            // a range waits for that room, so each such step's ranges close before the next.
            if block % (2 * period) == period || block == ranges * per_file || period > per_file {
                close(store);
            }
            // reason: the closing thread drains until finality's next commit fits, which
            // that commit then interleaves with the rest of its drain.
            let closing = store.closing().lock();
            while !store.overlay().read().admitted(period as usize).unwrap() {
                assert!(store.drain(&closing, None).unwrap());
            }
            drop(closing);
        }
        parent = header;
    }
    headers.retain(|header| header.number < ranges * per_file);
    (first, headers)
}

/// The key of the `System` storage value `name`.
fn system(name: &[u8]) -> Vec<u8> {
    [sp_crypto_hashing::twox_128(b"System"), sp_crypto_hashing::twox_128(name)].concat()
}

/// The `System.Account` key of the account whose bytes are all one.
fn account() -> Vec<u8> {
    let id = [1; 32];
    [system(b"Account"), sp_crypto_hashing::blake2_128(&id).to_vec(), id.to_vec()].concat()
}

/// `key`'s value after each of `headers` as `history` reads it, or the failure naming its block.
fn read(
    history: &crate::import::History,
    key: &[u8],
    headers: &[Header],
) -> Vec<(u32, Option<Vec<u8>>)> {
    let entry = Entry::Main(Entry::of(key).into_owned());
    headers
        .iter()
        .map(|header| {
            let (row, _) = history.point_row(
                &entry,
                header.number,
                key,
                Provenance::Applied,
                &mut shukuzo_core::memory::Charge::default(),
            );
            let row = match row {
                Ok(row) => row,
                Err(error) => panic!("{entry:?} at {}: {error}", header.number),
            };
            let value = row
                .map(|row| file::storage(row.payload()).unwrap().map(|value| value.bytes.to_vec()));
            (header.number, value.flatten())
        })
        .collect()
}

/// A prune refused by two catalogue changes during one closing releases closing, which closes
/// the next range, and pruning after it runs again.
#[test]
fn closing_continues_after_a_refused_prune() {
    let mut chain = Signed::new();
    chain.headers[0].number = 1;
    let directory = shukuzo_test_utils::directory::scratch();
    let store = chain.open_pruned(
        directory.path(),
        crate::pruning::Pruning {
            states: core::num::NonZeroU32::new(1),
            blocks: core::num::NonZeroU32::new(1),
        },
    );
    let mut closed = Vec::new();
    let left = crate::prune::tests::change_revisions(&store);
    let _ = close_behind_finality(
        &chain,
        &store,
        2,
        |_| Vec::new(),
        |_, blocks| {
            if closed.is_empty() {
                *left.lock() = 2;
            }
            closed.push(blocks);
        },
    );
    assert_eq!(*left.lock(), 0);
    let per_file = store.chain().blocks_per_file();
    assert!(closed.contains(&(per_file..=2 * per_file - 1)), "{closed:?}");
    assert!(matches!(store.prune(), Ok(Some(_))));
}

/// A store keeping every item closes each file range after finality has frozen generations past
/// its end, so `System.EventCount`, first written within a range, has no snapshot before its
/// closing writes one from the range's last block: it reads at every closed block from its first
/// write, and is absent before it.
#[test]
fn items_first_written_in_a_range_close_behind_finality() {
    let chain = Signed::new();
    let directory = shukuzo_test_utils::directory::scratch();
    let store = chain.open(directory.path(), None);
    let mut closed = Vec::new();
    let (first, headers) = close_behind_finality(
        &chain,
        &store,
        3,
        |_| Vec::new(),
        |_, blocks| {
            closed.push(blocks);
        },
    );
    assert_eq!(closed.len(), 4);
    let head = store.finalized(None).unwrap().unwrap();
    let events = system(b"EventCount");
    let history = store
        .history(
            &head,
            &[crate::import::Requested {
                entries: BTreeSet::from([Entry::Main(Entry::of(&events).into_owned())]),
                blocks: first..=3 * BLOCKS_PER_FILE - 1,
            }],
            None,
        )
        .unwrap();
    let expected: Vec<_> = headers
        .iter()
        .map(|header| {
            let value = if header.number >= store.chain().blocks_per_file() + 4 {
                Some((header.number % 5 + 1).encode())
            } else {
                None
            };
            (header.number, value)
        })
        .collect();
    assert_eq!(read(&history, &events, &headers), expected);
}

/// The key of the `Kept` map `name` at the account whose bytes are all one.
fn kept_key(name: &str) -> Vec<u8> {
    [frame_decode::storage::encode_storage_key_prefix("Kept", name).as_slice(), &[1; 32]].concat()
}

/// A runtime whose `Kept` pallet declares maps keyed by `AccountId32` named `names`.
fn kept_runtime(names: &[&'static str]) -> Vec<u8> {
    let entries: Vec<_> = names
        .iter()
        .map(|&name| (name, scale_info::meta_type::<sp_core::crypto::AccountId32>()))
        .collect();
    crate::import::tests::kept::runtime_for(false, &entries)
}

/// One native member, version and posting list.
type IndexRow = (Vec<u8>, u32, Vec<u8>);

/// The rows of the index file `kind` at `from` that `store` pins.
pub(crate) fn index_rows(store: &Arc<Store>, kind: &Kind, from: u32) -> BTreeSet<IndexRow> {
    let file::ReadFile { kind: _, range: _, rows, charge: _charge } = file::read_selected_test(
        &mut store.pin(kind, from).unwrap().reader().unwrap(),
        store.chain(),
        &crate::store::tests::budget(),
        (kind, from),
    )
    .unwrap();
    rows.into_iter().map(|row| (row.key().to_vec(), row.block, row.payload().to_vec())).collect()
}

/// The three intervals agree with the per-entry fold for `:code`, reconstruction and values after
/// each close, before pruning runs, and once it has, in a store bootstrapped above genesis whose
/// code changes, back too, keeping every block or a pruning window.
#[test]
fn code_history_follows_the_intervals_before_and_after_pruning() {
    let chain = Signed::new();
    let first = chain.headers[0].number + 1;
    let per_file = chain.blocks_per_file;
    let (old, new) = (kept_runtime(&["Written"]), kept_runtime(&["Written", "Second"]));
    for window in [None, Some(per_file / 2)] {
        let directory = shukuzo_test_utils::directory::scratch();
        let store = chain.open(directory.path(), window);
        let _ = close_behind_finality(
            &chain,
            &store,
            3,
            |block| match block {
                block
                    if block == first + 1
                        || block == per_file + 3
                        || block == 2 * per_file + per_file / 2 =>
                {
                    vec![(well_known_keys::CODE.to_vec(), Some(new.clone()))]
                }
                block if block == first + 2 || block == 2 * per_file => {
                    vec![(well_known_keys::CODE.to_vec(), Some(old.clone()))]
                }
                _ => Vec::new(),
            },
            |store, _| {
                crate::availability::tests::assert_intervals(store);
            },
        );
        crate::availability::tests::assert_intervals(&store);
    }
}

/// A store keeping every entry, bootstrapped with `:code` it never changes, keeps the code
/// snapshot below its window while a later prune removes the Merkle values after it. Code history
/// answers there from the identity rows, and an interval proof of `:code` at a window block
/// commits to that block alone, so each is proven below the committed head.
#[test]
fn unchanged_code_across_pruned_witnesses_is_proven_in_the_window() {
    let chain = Signed::new();
    let per_file = chain.blocks_per_file;
    let directory = shukuzo_test_utils::directory::scratch();
    let store = chain.open(directory.path(), Some(per_file / 2));
    let _ = close_behind_finality(&chain, &store, 3, |_| Vec::new(), |_, _| {});
    let code = Entry::Main(Entry::of(well_known_keys::CODE).into_owned());
    let published = store.core().published.load_full();
    let snapshot = Kind::Storage(file::Storage::Snapshot(code.clone()));
    let window = crate::prune::window(&store, &published.published).unwrap();
    assert_eq!(window, 81..=96, "the window kept after the prune");
    assert!(
        published.published.catalogue.range(&snapshot, ..*window.start()).next().is_some(),
        "the code snapshot stays below the window"
    );
    drop(published);
    let budget = Arc::new(shukuzo_core::memory::Budget::try_new(64 << 20).unwrap());
    let entries = BTreeSet::from([code]);
    for number in 81..=95 {
        let proof =
            crate::proof::produce::interval(&store, number..=number, &entries, None).unwrap();
        let _ = proof.verify(store.chain(), &budget).unwrap();
    }
    let head = crate::proof::produce::interval(&store, 96..=96, &entries, None);
    assert!(
        matches!(head, Err(StoreError::UnclosedHistory { last: 95 })),
        "the committed head stays refused, in the range still open: {head:?}"
    );
    crate::availability::tests::assert_intervals(&store);
}

#[derive(scale_info::TypeInfo)]
#[expect(dead_code, reason = "the test declares the runtime's event metadata")]
enum KeptPhase {
    ApplyExtrinsic(u32),
    Finalization,
    Initialization,
}

#[derive(scale_info::TypeInfo)]
#[expect(dead_code, reason = "the test declares the runtime's event metadata")]
struct KeptEventRecord {
    phase: KeptPhase,
    event: KeptRuntimeEvent,
    topics: Vec<[u8; 32]>,
}

#[derive(scale_info::TypeInfo)]
#[expect(dead_code, reason = "the test declares the runtime's event metadata")]
enum KeptRuntimeEvent {
    Kept(KeptEvent),
}

#[derive(scale_info::TypeInfo)]
#[expect(dead_code, reason = "the test declares the runtime's event metadata")]
enum KeptEvent {
    Seen(sp_core::crypto::AccountId32),
}

pub(crate) fn kept_event_runtime(name: &'static str) -> Vec<u8> {
    let mut entries = vec![v14::StorageEntryMetadata {
        name,
        modifier: v14::StorageEntryModifier::Default,
        ty: v14::StorageEntryType::Plain(scale_info::meta_type::<Vec<KeptEventRecord>>()),
        default: vec![0],
        docs: Vec::new(),
    }];
    entries.extend(["Written", "Second"].map(|name| v14::StorageEntryMetadata {
        name,
        modifier: v14::StorageEntryModifier::Default,
        ty: v14::StorageEntryType::Map {
            hashers: vec![v14::StorageHasher::Identity],
            key: scale_info::meta_type::<sp_core::crypto::AccountId32>(),
            value: scale_info::meta_type::<u32>(),
        },
        default: 0_u32.encode(),
        docs: Vec::new(),
    }));
    shukuzo_test_support::runtime::metadata_code(
        1,
        1,
        shukuzo_test_support::runtime::pallets_metadata(vec![v14::PalletMetadata {
            name: "Kept",
            storage: Some(v14::PalletStorageMetadata { prefix: "Kept", entries }),
            calls: None,
            event: Some(v14::PalletEventMetadata { ty: scale_info::meta_type::<KeptEvent>() }),
            constants: Vec::new(),
            error: None,
            index: 0,
        }]),
    )
}

pub(crate) fn kept_account_index() -> Entry {
    Entry::Index(scale_info::Path::from_segments_unchecked([
        "sp_core".to_owned(),
        "crypto".to_owned(),
        "AccountId32".to_owned(),
    ]))
}

#[test]
fn packed_index_keeps_disconnected_declaration_domains() {
    let ranges = [32..=39, 48..=63];
    let pending = shukuzo_test_utils::directory::scratch();
    let mut output = tempfile::tempfile().unwrap();
    let binding =
        (sp_core::H256::zero(), 5_u8, 1_u8, file::Range::Changes(32..=63), 32_u32).encode();
    let mut writer = Packed::try_new(
        pending.path(),
        &binding,
        file::Domain { first: 32, last: 63 },
        64 << 20,
        &mut output,
    )
    .unwrap();
    let mut facts = Vec::new();
    for range in ranges {
        let (next, fact) = writer
            .append(
                RegionKey {
                    entry: Some(kept_account_index()),
                    role: RegionRole::IndexChanges,
                    from: *range.start(),
                },
                file::Domain { first: *range.start(), last: *range.end() },
                file::packed::Arrays::Absent,
                file::raw::paged::Source::Rows(&mut |_| Ok(())),
            )
            .expect("each separate Index domain fits one physical file");
        writer = next;
        facts.push(fact);
    }
    let (_, directory, _) = writer.finish().unwrap();
    assert_eq!(directory.len(), 2);
    assert_eq!(
        facts.into_iter().map(|fact| fact.region.domain()).collect::<Vec<_>>(),
        [file::Domain { first: 32, last: 39 }, file::Domain { first: 48, last: 63 }],
    );
}

/// One finality step longer than the window raises the window past finalized ranges still open,
/// across a runtime upgrade, child trie changes and changes of the account index's sources inside
/// them; pruning after the first of them closes keeps what each next close reads, so every one
/// closes.
#[test]
fn ranges_below_a_risen_window_still_close() {
    let names = ["Written", "Second"];
    let chain = Signed::bootstrapped(vec![(
        None,
        names
            .map(|name| (kept_key(name), Some(0_u32.encode())))
            .into_iter()
            .chain([(well_known_keys::CODE.to_vec(), Some(kept_runtime(&names[..1])))])
            .collect(),
    )]);
    let per_file = chain.blocks_per_file;
    let upgrade = kept_runtime(&names);
    let directory = shukuzo_test_utils::directory::scratch();
    let store = chain.open(directory.path(), Some(4 * per_file));
    let mut closed = Vec::new();
    let _ = close_behind_finality_every(
        &chain,
        &store,
        8,
        8 * per_file,
        |block| {
            let mut changes = Vec::new();
            if block == per_file + per_file / 2 {
                changes.push((well_known_keys::CODE.to_vec(), Some(upgrade.clone())));
            }
            if block.is_multiple_of(per_file / 4) {
                changes.extend(names.map(|name| (kept_key(name), Some(block.encode()))));
            }
            let child = vec![(b"c".to_vec(), Some(block.encode()))];
            (changes, vec![(b"child".to_vec(), child)])
        },
        |_, blocks| closed.push(*blocks.end()),
    );
    let ends = closed.iter().filter(|end| (*end + 1).is_multiple_of(per_file));
    assert_eq!(
        ends.copied().collect::<Vec<_>>(),
        (1..=8).map(|range| range * per_file - 1).collect::<Vec<_>>()
    );
}

/// In a store keeping every entry over a four-range window, every block of the window answers
/// the account index after each close and pruning pass, from the window's first block and across
/// the boundary of the range just closed, whether finality follows the blocks closely or arrives
/// eight ranges at a time, more than the window above the previous finalized head.
#[test]
fn index_answers_every_window_block_across_closes_and_pruning() {
    let names = ["Written", "Second"];
    let chain = Signed::bootstrapped(vec![(
        None,
        names
            .map(|name| (kept_key(name), Some(0_u32.encode())))
            .into_iter()
            .chain([(well_known_keys::CODE.to_vec(), Some(kept_runtime(&names)))])
            .collect(),
    )]);
    let first = chain.headers[0].number + 1;
    let per_file = chain.blocks_per_file;
    let index = kept_account_index();
    let written = |block: u32| {
        let mut changes = Vec::new();
        if block.is_multiple_of(per_file / 4) {
            let value = (block / (per_file / 4)).is_multiple_of(2).then(|| block.encode());
            changes.extend(names.map(|name| (kept_key(name), value.clone())));
        }
        (changes, Vec::new())
    };
    let archived = shukuzo_test_utils::directory::scratch();
    let archive = chain.open(archived.path(), None);
    let _ = close_behind_finality_every(&chain, &archive, 24, per_file / 8, written, |_, _| {});
    for period in [per_file / 8, 8 * per_file] {
        let directory = shukuzo_test_utils::directory::scratch();
        let store = chain.open(directory.path(), Some(4 * per_file));
        let refused = |store: &Arc<Store>| {
            let head = store.finalized(None).unwrap().unwrap();
            let window = store.window();
            let last = window.head.unwrap();
            let floor = window.start.max(first);
            let start = floor.max(crate::import::keys_after(first));
            if start <= last {
                // Closed files and the open range can deliver the same postings in different groups.
                let postings = |store| {
                    let mut rows = keys_rows(store, &index, start..=last);
                    rows.sort_unstable_by(|left, right| {
                        (left.key(), left.block).cmp(&(right.key(), right.block))
                    });
                    rows
                };
                assert_eq!(postings(store), postings(&archive), "blocks {start}..={last}");
            }
            let mut refused = Vec::new();
            for start in (floor..=last).step_by(3) {
                for end in [last, last / per_file * per_file - 1] {
                    if end < start {
                        continue;
                    }
                    let answer = store
                        .history(
                            &head,
                            &[crate::import::Requested {
                                entries: BTreeSet::from([index.clone()]),
                                blocks: start..=end,
                            }],
                            None,
                        )
                        .and_then(|history| history.files(&index, start..=end, |_, _| Ok(())));
                    if let Err(error) = answer {
                        refused.push((start..=end, error.to_string()));
                    }
                }
            }
            refused
        };
        let mut closes = Vec::new();
        let _ = close_behind_finality_every(&chain, &store, 24, period, written, |_, blocks| {
            // reason: the pass after the previous close has run; this close's runs next.
            closes.push((blocks, refused(&store)));
        });
        closes.push((0..=0, refused(&store)));
        let refusals =
            closes.into_iter().filter(|(_, refused)| !refused.is_empty()).collect::<Vec<_>>();
        assert!(
            refusals.is_empty(),
            "finality every {period} blocks: {} closes refuse window blocks, first {:?}",
            refusals.len(),
            refusals.first()
        );
    }
}

/// A store of six closed ranges keeping the blocks of its last `window` ranges, or every block,
/// whose `Kept` maps remove and insert again their key at the account of all ones every quarter
/// range, with its account index.
fn kept_index_store(directory: &std::path::Path, window: Option<u32>) -> (Arc<Store>, Entry) {
    let names = ["Written", "Second"];
    let chain = Signed::bootstrapped(vec![(
        None,
        names
            .map(|name| (kept_key(name), Some(0_u32.encode())))
            .into_iter()
            .chain([(well_known_keys::CODE.to_vec(), Some(kept_runtime(&names)))])
            .collect(),
    )]);
    let per_file = chain.blocks_per_file;
    let store = chain.open(directory, window.map(|ranges| ranges * per_file));
    let _ = close_behind_finality_every(
        &chain,
        &store,
        6,
        per_file / 8,
        |block| {
            let mut changes = Vec::new();
            if block.is_multiple_of(per_file / 4) {
                let value = (block / (per_file / 4)).is_multiple_of(2).then(|| block.encode());
                changes.extend(names.map(|name| (kept_key(name), value.clone())));
            }
            (changes, Vec::new())
        },
        |_, _| {},
    );
    (store, kept_account_index())
}

#[test]
fn the_state_window_retires_whole_index_files() {
    let chain = Signed::bootstrapped(vec![(
        None,
        vec![(well_known_keys::CODE.to_vec(), Some(kept_event_runtime("Events")))],
    )]);
    let per_file = chain.blocks_per_file;
    let index = kept_account_index();
    let kind = |family: crate::import::Occurrence| {
        Kind::Storage(file::Storage::Changes(family.entry(&index).unwrap()))
    };
    let keys = kind(crate::import::Occurrence::Keys);
    let events = kind(crate::import::Occurrence::Events);
    let signers = kind(crate::import::Occurrence::Signers);
    let window = core::num::NonZeroU32::new(per_file);
    for (states, blocks) in [(window, None), (None, window)] {
        let directory = shukuzo_test_utils::directory::scratch();
        let store = chain.open_pruned(directory.path(), crate::pruning::Pruning { states, blocks });
        let _ = close_behind_finality_every(
            &chain,
            &store,
            4,
            per_file / 8,
            |_| (Vec::new(), Vec::new()),
            |_, _| {},
        );
        let facts = store.core().facts();
        let file_at = |kind: &Kind, block| {
            facts
                .catalogue
                .overlapping(kind, &(block..=block))
                .next()
                .map(|(_, held)| held.record().file)
        };
        let last = 4 * per_file - 1;
        let state = file_at(&keys, last).unwrap();
        assert_eq!(file_at(&events, last), Some(state));
        assert_eq!(file_at(&signers, last), Some(state));
        let earlier = per_file;
        assert_eq!(file_at(&keys, earlier).is_some(), states.is_none());
        assert_eq!(file_at(&events, earlier), file_at(&keys, earlier));
        assert_eq!(file_at(&signers, earlier), file_at(&keys, earlier));
        let published = store.core().published.load_full();
        let public = published.public_catalogue();
        assert_eq!(public.row(&(signers.clone(), earlier)).is_ok(), states.is_none());
        assert_eq!(public.row(&(events.clone(), earlier)).is_ok(), states.is_none());
        if states.is_some() {
            assert_eq!(file_at(&keys, last - 1), Some(state));
            drop((published, facts, store));
            let pruning = crate::pruning::Pruning { states: core::num::NonZeroU32::new(2), blocks };
            let store = chain.reopen_pruned(directory.path(), pruning);
            assert_eq!(store.prune().unwrap(), Some(last));
            assert_eq!(store.core().facts().first_kept, last);
            let proof = crate::proof::produce::interval(
                &store,
                last..=last,
                &BTreeSet::from([index.clone()]),
                None,
            )
            .unwrap();
            let _ = proof.verify(store.chain(), &crate::store::tests::budget()).unwrap();
        }
    }
}

/// The rows a lookup of the Keys of `index` over `blocks` answers in `store`.
fn keys_rows(
    store: &Arc<Store>,
    index: &Entry,
    blocks: RangeInclusive<u32>,
) -> Vec<file::raw::Row> {
    let finalized = store.finalized(None).unwrap().unwrap();
    let requested = crate::import::Requested {
        entries: BTreeSet::from([index.clone()]),
        blocks: blocks.clone(),
    };
    let history = Arc::new(store.history(&finalized, &[requested], None).unwrap());
    let budget = Arc::new(shukuzo_core::memory::Budget::try_new(64 << 20).unwrap());
    let occurrence = crate::import::Occurrence::Keys;
    let (prepared, refusal) = store
        .prepare_lookup(
            history,
            index.clone(),
            occurrence,
            blocks,
            crate::import::Direction::Forward,
            &budget,
        )
        .unwrap();
    assert!(refusal.is_none(), "{refusal:?}");
    let mut charge = budget.charge(0).unwrap();
    crate::import::index::prepare::tests::collect(&prepared, &[], usize::MAX, &mut charge).unwrap()
}

/// The catalogue keys of the Keys files of `index` in `store` that `outside` selects by blocks.
fn keys_files<F: Fn(&RangeInclusive<u32>) -> bool>(
    store: &Store,
    index: &Entry,
    outside: F,
) -> Vec<(Kind, u32)> {
    let physical = crate::import::Occurrence::Keys.entry(index).unwrap();
    let published = store.core().facts();
    let mut found = Vec::new();
    for kind in [file::Storage::Snapshot(physical.clone()), file::Storage::Changes(physical)]
        .map(Kind::Storage)
    {
        for (key, row) in published.catalogue.range(&kind, ..) {
            if outside(&row.record().range.blocks()) {
                found.push(key.clone());
            }
        }
    }
    found
}

/// A store keeping a two-range window, whose pruning dropped the account index's files of the
/// ranges below it, answers the index's lookups from each window block to the head with the rows
/// of an archive store.
#[test]
fn a_pruned_window_answers_index_lookups_as_an_archive() {
    let (archived, kept) =
        (shukuzo_test_utils::directory::scratch(), shukuzo_test_utils::directory::scratch());
    let (archive, index) = kept_index_store(archived.path(), None);
    let (pruned, _) = kept_index_store(kept.path(), Some(2));
    let window = pruned.window();
    let (start, head) = (window.start, window.head.unwrap());
    let below = |blocks: &RangeInclusive<u32>| *blocks.end() < start;
    assert_eq!(keys_files(&pruned, &index, below), []);
    assert_ne!(keys_files(&archive, &index, below), []);
    assert_ne!(keys_rows(&archive, &index, start..=head), []);
    let step = usize::try_from(pruned.chain().blocks_per_file() / 2).unwrap();
    for from in (start..=head).step_by(step) {
        let answered = keys_rows(&pruned, &index, from..=head);
        assert_eq!(answered, keys_rows(&archive, &index, from..=head), "from {from}");
    }
}

/// An archive store's account index lookups over a band of ranges far from its first block read
/// only the band's index files: with every other one forgotten, they answer the same rows.
#[test]
fn index_lookups_over_a_band_read_only_its_files() {
    let directory = shukuzo_test_utils::directory::scratch();
    let (store, index) = kept_index_store(directory.path(), None);
    let per_file = store.chain().blocks_per_file();
    let band = 3 * per_file..=5 * per_file - 1;
    let held = keys_rows(&store, &index, band.clone());
    assert_ne!(held, []);
    let outside = keys_files(&store, &index, |blocks| {
        blocks.end() < band.start() || blocks.start() > band.end()
    });
    assert!(outside.iter().any(|(_, from)| *from < *band.start()), "{outside:?}");
    let mut published = store.core().facts();
    let write = store.core().db.begin_write().unwrap();
    let mut files = crate::store::tests::advance(&write, crate::store::FILES).unwrap();
    for key in &outside {
        assert!(files.remove(key).unwrap().is_some());
        published.remove(key);
    }
    drop(files);
    store.commit_flushed(write, published).unwrap();
    assert_eq!(keys_rows(&store, &index, band), held);
}

/// An interval proof of the account index over a span across two ranges far from the first
/// history point names, of the store's Index files, only those holding the Keys changes over the
/// span, and it verifies.
#[test]
fn an_index_interval_proof_names_only_the_changes_over_its_span() {
    let directory = shukuzo_test_utils::directory::scratch();
    let (store, index) = kept_index_store(directory.path(), None);
    let per_file = store.chain().blocks_per_file();
    let span = 3 * per_file - 2..=3 * per_file + 1;
    let keys = Kind::Storage(file::Storage::Changes(
        crate::import::Occurrence::Keys.entry(&index).unwrap(),
    ));
    let published = store.core().facts();
    let (mut indexed, mut over) = (BTreeSet::new(), BTreeSet::new());
    for kind in published.catalogue.kinds() {
        if !matches!(
            kind,
            Kind::Storage(
                file::Storage::Snapshot(Entry::Index(_)) | file::Storage::Changes(Entry::Index(_))
            )
        ) {
            continue;
        }
        for (_, row) in published.catalogue.range(kind, ..) {
            let record = row.record();
            let blocks = record.range.blocks();
            let _ = indexed.insert(record.file.hash());
            if *kind == keys && blocks.start() <= span.end() && blocks.end() >= span.start() {
                let _ = over.insert(record.file.hash());
            }
        }
    }
    drop(published);
    assert_eq!(over.len(), 1, "{over:?}");
    let proof =
        crate::proof::produce::interval(&store, span, &BTreeSet::from([index]), None).unwrap();
    let crate::proof::kind::Kind::Interval { files, blocks: _, entries: _, merkle: _ } =
        &proof.kind
    else {
        panic!("interval proof")
    };
    let named = files.iter().map(File::hash).filter(|hash| indexed.contains(hash));
    assert_eq!(named.collect::<BTreeSet<_>>(), over);
    let _ = proof.verify(store.chain(), &crate::store::tests::budget()).unwrap();
}

/// A one-state window keeps no Index file ending below it, every read of an index being over its
/// own blocks, after closing and pruning several ranges that change a member's value and after a
/// reopen.
#[test]
fn one_state_window_keeps_no_index_file_below_it() {
    let names = ["Written", "Second"];
    let chain = Signed::bootstrapped(vec![(
        None,
        names
            .map(|name| (kept_key(name), Some(0_u32.encode())))
            .into_iter()
            .chain([(well_known_keys::CODE.to_vec(), Some(kept_runtime(&names)))])
            .collect(),
    )]);
    let directory = shukuzo_test_utils::directory::scratch();
    let store = chain.open(directory.path(), Some(1));
    let per_file = chain.blocks_per_file;
    let _ = close_behind_finality_every(
        &chain,
        &store,
        4,
        per_file / 8,
        |block| {
            let changes = if block.is_multiple_of(per_file / 4) {
                vec![(kept_key("Written"), Some(block.encode()))]
            } else {
                Vec::new()
            };
            (changes, Vec::new())
        },
        |_, _| {},
    );

    let below = |store: &Arc<Store>| {
        let at = store.finalized(None).unwrap().unwrap().header().number;
        assert_eq!(store.window().start, at);
        keys_files(store, &kept_account_index(), |blocks| *blocks.end() < at)
    };
    assert_eq!(below(&store), []);
    let pruning = store.pruning().clone();
    drop(store);
    let reopened = chain.reopen_pruned(directory.path(), pruning);
    assert_eq!(below(&reopened), []);

    let head = reopened.finalized(None).unwrap().unwrap();
    let at = head.header().number;
    let index = kept_account_index();
    let occurrence = crate::import::Occurrence::Keys;
    let physical = occurrence.entry(&index).unwrap();
    let kind = Kind::Storage(file::Storage::Changes(physical));
    // A store can reopen without derived regions after a change in derivation; closing writes
    // them again.
    let mut published = reopened.core().facts();
    let existing = published.catalogue.range(&kind, ..=at).next_back();
    if let Some((key, kept)) = existing
        && kept.record().range.blocks().contains(&at)
    {
        let key = key.clone();
        let write = reopened.core().db.begin_write().unwrap();
        let mut files = crate::store::tests::advance(&write, crate::store::FILES).unwrap();
        let _ = files.remove(&key).unwrap();
        drop(files);
        published.remove(&key);
        reopened.commit_flushed(write, published).unwrap();
        reopened.close_all().unwrap();
        assert!(reopened.core().facts().catalogue.contains_key(&key));
    }
    let budget = Arc::new(shukuzo_core::memory::Budget::try_new(64 << 20).unwrap());
    let history = reopened
        .history(
            &head,
            &[crate::import::Requested {
                entries: BTreeSet::from([index.clone()]),
                blocks: at..=at,
            }],
            Some(&budget),
        )
        .unwrap();
    let before = reopened.revision();
    let (prepared, refusal) = reopened
        .prepare_lookup(
            Arc::new(history),
            index,
            occurrence,
            at..=at,
            crate::import::Direction::Forward,
            &budget,
        )
        .unwrap();
    assert!(refusal.is_none(), "{refusal:?}");
    assert_eq!(reopened.revision(), before, "a lookup publishes nothing");
    let mut charge = budget.charge(0).unwrap();
    assert_eq!(
        crate::import::index::prepare::tests::collect(&prepared, &[], 0, &mut charge).unwrap(),
        []
    );
}

/// Eight one-block segments, each holding a row of two entries, closed into one
/// changes file per entry, checked through their public logical counts and values.
fn kept_inputs() -> (shukuzo_test_utils::directory::Scratch, Arc<Store>, u32, Vec<Vec<u8>>) {
    let directory = shukuzo_test_utils::directory::scratch();
    let store = open(directory.path(), &[]);
    seed(&store);
    {
        let _import = store.import_lock().upgradable_read();
        assert_eq!(store.close().unwrap(), Some(29..=31));
    }
    let end = 2 * BLOCKS_PER_FILE - 1;
    let keys = vec![b"alpha".to_vec(), b"beta".to_vec()];
    let page = file::PAGE_BYTES;
    for number in BLOCKS_PER_FILE..BLOCKS_PER_FILE + 8 {
        let rows = keys
            .iter()
            .map(|key| {
                let value = vec![number as u8 ^ key[0]; page * 3 / 10];
                change(
                    KeyRef::Storage { child: None, key },
                    number,
                    Some(StorageBytes::inline(&value)),
                )
                .unwrap()
            })
            .collect();
        segment_rows(&store, rows).unwrap();
    }
    segment_through(&store, end).unwrap();
    // reason: the segments cover the range, so the headers' advance adds none.
    let headers = advance(&store, end, &[], false);
    let mut authorities = store.authority_set();
    let _ = authorities
        .follow(headers.last().unwrap(), None, authorities.set_id(), authorities.voters().set())
        .unwrap();
    let write = store.core().db.begin_write().unwrap();
    authorities.write(&write, crate::store::Recorder::Client).unwrap();
    store.commit_flushed(write, store.core().facts()).unwrap();
    store.replace_authorities(authorities);
    (directory, store, end, keys)
}

fn merkle_segments(store: &Store) -> usize {
    let merkle = Kind::Chain(file::Chain::Merkle);
    store.core().published.load().published.catalogue.range(&merkle, BLOCKS_PER_FILE..).count()
}

#[test]
fn packed_files_are_identical_across_closings() {
    let write = || {
        let (_directory, store, end, _) = kept_inputs();
        assert_eq!(
            close::close(&store).unwrap(),
            Some(file::Range::Changes(BLOCKS_PER_FILE..=end))
        );
        let files = store.core().db.begin_read().unwrap().open_table(crate::store::FILES).unwrap();
        files
            .iter()
            .unwrap()
            .map(|row| {
                let (key, record) = row.unwrap();
                (key.value(), record.value())
            })
            .filter(|((kind, from), _)| *from >= BLOCKS_PER_FILE && !segment(&store, kind, *from))
            .map(|(key, record)| {
                let bytes = fs::read(store.core().directory.join(record.file.name())).unwrap();
                (key, (record, bytes))
            })
            .collect::<BTreeMap<_, _>>()
    };
    assert_eq!(write(), write());
}

#[test]
fn closing_decodes_within_slice_intersections() {
    let (_directory, store, end, keys) = kept_inputs();
    assert_eq!(
        merkle_segments(&store),
        9,
        "each changed block is one segment, and one more holds the unchanged rest of the range"
    );
    {
        let _import = store.import_lock().upgradable_read();
        assert_eq!(
            close::close(&store).unwrap(),
            Some(file::Range::Changes(BLOCKS_PER_FILE..=end))
        );
    }
    let read = store.core().db.begin_read().unwrap();
    let files = read.open_table(crate::store::FILES).unwrap();
    for key in &keys {
        let entry = Entry::Main(Entry::of(key).into_owned());
        let record = files
            .get((Kind::Storage(file::Storage::Changes(entry.clone())), BLOCKS_PER_FILE))
            .unwrap()
            .unwrap()
            .value();
        assert_eq!(record.writes.iter().collect::<Vec<_>>(), [&(entry, 8)]);
        let bytes = fs::read(store.core().directory.join(record.file.name())).unwrap();
        let kind = Kind::Storage(file::Storage::Changes(Entry::Main(Entry::of(key).into_owned())));
        let (_, _, actual) = selected_native(&bytes, Some((&kind, BLOCKS_PER_FILE)));
        let expected = (BLOCKS_PER_FILE..BLOCKS_PER_FILE + 8)
            .map(|number| {
                file::raw::storage(
                    key,
                    number,
                    Some(StorageBytes::inline(&vec![
                        number as u8 ^ key[0];
                        file::PAGE_BYTES * 3 / 10
                    ])),
                    file::READ_BYTES,
                )
                .unwrap()
            })
            .collect::<Vec<_>>();
        assert_eq!(actual, expected);
    }
}

#[test]
fn historical_values_survive_two_file_ranges() {
    let prefix = [0x1D; 32];
    let keys = (0_u32..1026)
        .map(|index| [prefix.as_slice(), &[0xA5; 70], &index.to_be_bytes()].concat())
        .collect::<Vec<_>>();
    let mut chain = Signed::bootstrapped(vec![(
        None,
        keys.iter().map(|key| (key.clone(), Some(vec![0; 32]))).collect(),
    )]);
    let boundary = chain.blocks_per_file;
    let bootstrap = boundary - 3;
    let last = 2 * boundary - 1;
    let changed = [bootstrap + 1, boundary, boundary + 2];
    let sampled = [bootstrap + 1, boundary - 1, boundary, boundary + 1, boundary + 2, last];
    chain.headers[0].number = bootstrap;
    let mut sdk = sp_state_machine::new_in_mem::<BlakeTwo256>();
    sdk.insert(
        vec![(
            None,
            chain.storage().top.into_iter().map(|(key, value)| (key, Some(value))).collect(),
        )],
        StateVersion::V1,
    );
    let directory = shukuzo_test_utils::directory::scratch();
    let store = chain.open(directory.path(), None);
    assert_eq!(store.chain().blocks_per_file(), boundary);
    let mut authorities = store.authority_set();
    let mut parent = chain.headers[0].clone();
    let mut states = Vec::new();
    for number in bootstrap + 1..=last {
        let changes = keys
            .iter()
            .enumerate()
            .filter(|(index, _)| [0, 1024, 1025].contains(index) && changed.contains(&number))
            .map(|(index, key)| {
                let mut value = vec![0; 32];
                value[20..24].copy_from_slice(&number.to_le_bytes());
                value[28..].copy_from_slice(&(index as u32).to_le_bytes());
                (key.clone(), Some(value))
            })
            .collect::<Vec<_>>();
        sdk.insert(vec![(None, changes.clone())], StateVersion::V1);
        let header = Header {
            number,
            parent_hash: parent.hash(),
            state_root: *sdk.root(),
            extrinsics_root: BlakeTwo256::ordered_trie_root(Vec::new(), StateVersion::V0),
            digest: shukuzo_test_support::history::digest(u64::from(number)),
        };
        let finalized = authorities
            .advance(core::slice::from_ref(&header), Some(&chain.justify(&header)))
            .unwrap()
            .unwrap();
        {
            let _import = store.import_lock().write();
            store
                .commit(
                    crate::Materialized::received(
                        &store.state().unwrap(),
                        header.clone(),
                        changes,
                        Vec::new(),
                    )
                    .unwrap(),
                    shukuzo_test_support::history::empty_body(),
                    finalized.justification(),
                )
                .unwrap();
        }
        let file_end = store.chain().is_file_range_end(number);
        if number.is_multiple_of(crate::limits::SEGMENT_BLOCKS) || file_end {
            store.close_all().unwrap();
        }
        if sampled.contains(&number) {
            states.push((header.clone(), sdk.clone()));
        }
        parent = header;
    }
    store.close_all().unwrap();
    let kind = Kind::Storage(file::Storage::Changes(Entry::Main(Entry::of(&prefix).into_owned())));
    let ranges = store
        .core()
        .db
        .begin_read()
        .unwrap()
        .open_table(crate::store::FILES)
        .unwrap()
        .range((kind.clone(), bootstrap)..=(kind, last))
        .unwrap()
        .map(|row| row.unwrap().1.value().range)
        .collect::<Vec<_>>();
    assert_eq!(
        ranges,
        [file::Range::Changes(bootstrap + 1..=boundary - 1), file::Range::Changes(boundary..=last),]
    );
    assert_eq!(states.iter().map(|(header, _)| header.number).collect::<Vec<_>>(), sampled);
    let mut comparisons = 0;
    for (header, expected) in states {
        let actual = sc_client_api::backend::Backend::state_at(
            &*store,
            header.hash(),
            sc_client_api::backend::TrieCacheContext::Untrusted,
        )
        .unwrap();
        for key in &keys {
            assert_eq!(
                actual.storage(key).unwrap(),
                expected.storage(key).unwrap(),
                "point block {} key {key:?}",
                header.number
            );
            comparisons += 1;
        }
        let args = || {
            let mut args = sp_state_machine::IterArgs::default();
            args.prefix = Some(&prefix);
            args
        };
        assert_eq!(
            actual.pairs(args()).unwrap().map(Result::unwrap).collect::<Vec<_>>(),
            expected.pairs(args()).unwrap().map(Result::unwrap).collect::<Vec<_>>(),
            "iteration block {}",
            header.number
        );
        comparisons += 1;
    }
    assert_eq!(comparisons, 6 * 1027);
}

#[test]
fn closing_bootstrap_prefix_ends_before_the_next_file_range() {
    let start = close::HistoryStart { flat: 14, history: 15, bootstrap: true };
    assert_eq!(close::complete_range(start, 31, 16), Some(15..=15));
}

/// A proof appended to a finalized block closes into the same block file whatever other closing
/// commits before the append: two stores append it to the same block, one after closing the
/// preceding range and one before.
#[test]
fn appended_proofs_close_the_same_whenever_the_preceding_range_closes() {
    for appended in [false, true] {
        let [early, late] = [true, false].map(|early| {
            let chain = Signed::new();
            let first = chain.headers[0].number + 1;
            let directory = shukuzo_test_utils::directory::scratch();
            let store = chain.open(directory.path(), None);
            let mut headers = vec![chain.headers[0].clone()];
            for number in first..2 * chain.blocks_per_file {
                let parent = headers.last().unwrap();
                let (header, changes) = chain.child(&store, parent, (b"key", number.encode()), &[]);
                crate::store::tests::import(
                    &store,
                    &header,
                    changes,
                    Vec::new(),
                    NewBlockState::Best,
                )
                .unwrap();
                headers.push(header);
            }
            let headers = headers[1..].iter().collect::<Vec<_>>();
            let (preceding, range) = headers.split_at((chain.blocks_per_file - first) as usize);
            let (justified, rest) = range.split_at(2);
            tests::finalize(
                &store,
                preceding,
                chain.justify(preceding[preceding.len() - 1]),
                Vec::new(),
            )
            .unwrap();
            if early {
                store.close_all().unwrap();
            }
            tests::finalize(&store, justified, chain.justify(justified[1]), Vec::new()).unwrap();
            if appended {
                store
                    .append_justification(
                        justified[0].hash(),
                        (sp_consensus_grandpa::GRANDPA_ENGINE_ID, chain.justify(justified[0])),
                    )
                    .unwrap();
            }
            store.close_all().unwrap();
            tests::finalize(&store, rest, chain.justify(rest[rest.len() - 1]), Vec::new()).unwrap();
            store.close_all().unwrap();
            crate::availability::tests::assert_intervals(&store);
            let read = store.core().db.begin_read().unwrap();
            let files = read
                .open_table(crate::store::FILES)
                .unwrap()
                .iter()
                .unwrap()
                .map(|row| {
                    let (key, record) = row.unwrap();
                    let record = record.value();
                    (key.value(), (record.file, record.range))
                })
                .collect::<BTreeMap<_, _>>();
            assert!(files.contains_key(&(Kind::Chain(file::Chain::Block), chain.blocks_per_file)));
            files
        });
        let differing =
            early.iter().filter(|(key, file)| late.get(*key) != Some(*file)).collect::<Vec<_>>();
        assert!(
            differing.is_empty() && early.len() == late.len(),
            "files differing by when the preceding range closed: {differing:?}"
        );
    }
}

/// A file range's closing merge reads its kept segments one place at a time: at 1, 32 and 127
/// kept segments, each writing a key's 1 MiB value, with Keys pages enough to train the file's
/// dictionary, its allocated peak grows only with the region it writes.
#[test]
fn closing_merge_workspace_is_independent_of_segment_count() {
    let measured = [1, 32, 127].map(closing_merge);
    for (sources, (peak, bytes)) in [1, 32, 127].iter().zip(&measured) {
        println!("{sources} segments: allocated {peak}, written {bytes}");
    }
    let (one, _) = measured[0];
    for (sources, (peak, _)) in [32, 127].iter().zip(&measured[1..]) {
        assert!(peak - one < 1 << 20, "{sources} segments: allocated {peak} against {one} at one");
    }
}

/// The allocated peak of the closing merge of one 128-segment file range whose main entry is
/// held as `sources` kept segments, and the bytes it writes.
fn closing_merge(sources: u32) -> (usize, u64) {
    let interval = crate::limits::SEGMENT_BLOCKS;
    let per_file = 128 * interval;
    let prefix = [0x6C_u8; 32];
    let key = |name: &[u8]| [prefix.as_slice(), name].concat();
    let directory = shukuzo_test_utils::directory::scratch();
    let mut chain = Signed::bootstrapped(vec![(None, vec![(key(b"long"), Some(vec![0; 4]))])]);
    chain.blocks_per_file = per_file;
    chain.headers[0].number = per_file - 1;
    let store = chain.open(directory.path(), None);
    // Pages enough to fill the file's sample and train its dictionary however few kept segments
    // write, so the sample is as large at every count.
    let filler = (0..file::raw::paged::SAMPLE)
        .map(|at| (at.wrapping_mul(2_654_435_761) >> 13) as u8 % 64 + 32)
        .collect::<Vec<_>>();
    for source in 0..sources {
        let first = per_file + source * interval;
        let mut rows = vec![
            change(
                KeyRef::Storage { child: None, key: &key(b"long") },
                first + 1,
                Some(StorageBytes::inline(&vec![source as u8 + 1; 1 << 20])),
            )
            .unwrap(),
        ];
        if source == 0 {
            rows.push(
                change(
                    KeyRef::Storage { child: None, key: &key(b"filler") },
                    first + 2,
                    Some(StorageBytes::inline(&filler)),
                )
                .unwrap(),
            );
        }
        for index in 0..16_u32 {
            rows.push(
                change(
                    KeyRef::Storage { child: None, key: &key(&index.to_be_bytes()) },
                    first + index,
                    Some(StorageBytes::inline(&[index as u8; 100])),
                )
                .unwrap(),
            );
        }
        // reason: each kept segment covers its own blocks, its last included.
        rows.push(
            change(
                KeyRef::Storage { child: None, key: b"segment end" },
                first + interval - 1,
                Some(StorageBytes::inline(&[])),
            )
            .unwrap(),
        );
        segment_rows(&store, rows).unwrap();
    }
    drop(store);
    // The page cache keeps what a read decodes within its own capacity: with none, the measured
    // peak is the merge's own.
    let store = Store::open_existing(
        directory.path(),
        chain.chain(),
        crate::Resources {
            hasher: crate::SeedableRandomState::fixed(),
            effects: crate::sync::testing::observed,
            budgets: crate::Budgets { cache_bytes: 0 },
        },
    )
    .unwrap();
    let state = store.state().unwrap();
    let kind =
        Kind::Storage(file::Storage::Changes(Entry::Main(Entry::of(&key(b"long")).into_owned())));
    let mut file = tempfile::tempfile().unwrap();
    let writing = close::Writing::try_new(&store).unwrap();
    let published = store.core().published.load_full();
    let (written, allocated) = crate::tests::allocated(|| {
        close::Writer::prepare(
            &writing,
            &published,
            &state,
            &kind,
            file::Range::Changes(per_file..=2 * per_file - 1),
        )
        .unwrap()
        .write(&mut file)
        .unwrap()
    });
    assert!(written.is_some());
    (allocated, file.metadata().unwrap().len())
}

/// Writes each key's newest version in the `storage` file at `from` that `published` holds
/// to its flat row, as the range's close applies it: a changes file's with its range, a
/// snapshot's where the key has no row.
pub(crate) fn drained_rows(
    store: &Store,
    write: &redb::WriteTransaction,
    published: &crate::store::Published,
    storage: &file::Storage,
    from: u32,
) -> Result<(), StoreError> {
    let kind = Kind::Storage(storage.clone());
    let Some(entry) = published.catalogue.get(&(kind.clone(), from)) else {
        return Err(StoreError::CatalogueMismatch);
    };
    let pin = entry.held(&store.chain().genesis_hash(), &kind);
    let domain = file::domain(&kind, pin.declared_range());
    let mut scan = file::raw::paged::rows::KeyRows::new(pin.sized()?, domain.blocks(), None);
    let mut newest = close::testing::Newest::new();
    while let Some(required) = scan.required()? {
        for row in scan.read(required)?.into_iter().flatten() {
            close::testing::newer(&mut newest, &row)?;
        }
    }
    close::testing::applied(
        &mut crate::state::flat::Tables::open(write)?,
        &kind,
        from,
        store.chain().blocks_per_file(),
        &newest,
    )
}
