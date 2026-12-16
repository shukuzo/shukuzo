//! Test stores publish their own writer output through closing's catalogue update.

use core::fmt;
use std::sync::Arc;

use redb::{ReadableDatabase as _, ReadableTable as _};
use shukuzo_core::memory::Budget;
use shukuzo_core::merkle::{Entry, StorageBytes};
use tempfile::NamedTempFile;

use crate::file::{self, File, Kind};
use crate::import::Changes;
use crate::{Store, StoreError};

/// A written test range awaiting publication to its target store.
pub(crate) struct Pending {
    store: Arc<Store>,
    temporary: NamedTempFile,
    kind: Kind,
    record: file::Record,
}

impl fmt::Debug for Pending {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Pending")
            .field("kind", &self.kind)
            .field("range", &self.record.range)
            .finish_non_exhaustive()
    }
}

/// Each key of a main or child storage file with its newest version, in key order: its block and
/// its value or deletion.
pub(crate) type Newest = Vec<(Vec<u8>, u32, Option<StorageBytes<Vec<u8>>>)>;

/// Keeps `row` where it is its key's newest version among the rows `newest` saw in key order.
pub(crate) fn newer(newest: &mut Newest, row: &file::Row) -> Result<(), StoreError> {
    let value = file::storage(row.payload())?.map(StorageBytes::into_owned);
    match newest.last_mut() {
        Some(last) if last.0 == row.key() => {
            if row.block >= last.1 {
                (last.1, last.2) = (row.block, value);
            }
        }
        _ => newest.push((Vec::from(row.key()), row.block, value)),
    }
    Ok(())
}

impl Pending {
    /// Publishes the range to the store's catalogue and flat state; a storage range returns its
    /// checked changes.
    pub(crate) fn record(self) -> Result<Option<Changes>, StoreError> {
        let Self { store, temporary, kind, record } = self;
        let from = *record.range.blocks().start();
        let file = record.file;
        // reason: the scratch file synchronizes before the catalogue locks are taken.
        persisted(&store, &temporary, &record)?;
        let _closing_guard = store.closing().lock();
        crate::close::checked(store.core(), &file);
        let pin = {
            let _files = store.core().files.read();
            crate::pin::open_row(store.core(), &store.chain().genesis_hash(), &kind, from, &record)?
        };
        // reason: a wider body range may already have closed from the same committed blocks.
        if superseded(&store, &kind, &record.range)? {
            pin.identity().retire();
            return opened(pin, &kind);
        }
        let removed = crate::close::removed(store.core(), &kind, record.range.blocks())?;
        let _files_guard = store.core().files.write();
        let _writing_guard = store.core().writing.lock();
        let transaction = store.core().db.begin_write()?;
        if !removed.matches(&transaction.open_table(crate::store::FILES)?)? {
            return Err(StoreError::CatalogueMismatch);
        }
        let points = match &kind {
            Kind::Storage(storage @ file::Storage::Changes(Entry::Main(_) | Entry::Child(_))) => {
                let row = crate::pin::open_row(
                    store.core(),
                    &store.chain().genesis_hash(),
                    &kind,
                    from,
                    &record,
                )?;
                crate::point::derive(row.into_sized()?, storage, from, None)?
            }
            Kind::Storage(_) | Kind::Chain(_) => None,
        };
        let output = crate::close::Written {
            kind: kind.clone(),
            record: record.clone(),
            blocks: crate::close::snapshot::Counts::new(),
            points,
        };
        publish_identity::<crate::code::history::CodeHash>(&transaction, &pin)?;
        publish_identity::<crate::code::history::HeapPages>(&transaction, &pin)?;
        crate::close::record(
            &store,
            transaction,
            vec![output],
            vec![removed],
            None,
            |_, next, _, metadata| {
                lowered_first(metadata, from)?;
                if let Some(view) = apply_fixture(&store, &pin, metadata)? {
                    next.view = view;
                }
                released_index(next, &record.range, store.chain().blocks_per_file());
                Ok(Vec::new())
            },
        )?;
        opened(pin, &kind)
    }
}

/// Copies the written file into the store's directory.
fn persisted(
    store: &Store,
    temporary: &NamedTempFile,
    record: &file::Record,
) -> Result<(), StoreError> {
    let file = record.file;
    let result = crate::close::persist_at(
        &store.core().directory,
        &store.core().writes,
        |destination| {
            let _ = std::io::copy(
                &mut temporary.reopen().map_err(crate::error::access(temporary.path()))?,
                destination,
            )
            .map_err(StoreError::Write)?;
            Ok(Some((file::raw::Claim { file, footer_crc: record.crc }, ())))
        },
        |_, ()| Ok(()),
    );
    crate::close::synced(&store.core().directory, &store.core().writes);
    result.map(drop)
}

/// Whether the store already holds a wider body range closed from the same committed blocks.
fn superseded(store: &Store, kind: &Kind, range: &file::Range) -> Result<bool, StoreError> {
    if !matches!(kind, Kind::Storage(file::Storage::Changes(Entry::Extrinsics))) {
        return Ok(false);
    }
    let read = store.core().db.begin_read()?;
    let files = read.open_table(crate::store::FILES)?;
    let latest = files
        .range((kind.clone(), 0)..=(kind.clone(), *range.blocks().start()))?
        .next_back()
        .transpose()?
        .map(|(_, held)| held.value().range);
    let Some(held) = latest else { return Ok(false) };
    let domain = file::domain(kind, range);
    let held = file::domain(kind, &held);
    Ok(held.first <= domain.first && held.last >= domain.last && held != domain)
}

/// Lowers the first recorded point to the range's, for a test store seeded below its imported
/// checkpoint.
fn lowered_first(metadata: &mut redb::Table<'_, u8, u32>, start: u32) -> Result<(), StoreError> {
    let first = metadata.get(crate::store::FIRST)?.map(|first| first.value());
    let point = if start == 0 { 0 } else { start + 1 };
    if first.is_none_or(|first| point < first) {
        let _ = metadata.insert(crate::store::FIRST, point)?;
    }
    Ok(())
}

/// The new view after seeding a fixture above the history head.
fn apply_fixture(
    store: &Store,
    pin: &crate::pin::Pin<'_>,
    metadata: &redb::Table<'_, u8, u32>,
) -> Result<Option<Arc<crate::store::view::View>>, StoreError> {
    let range = pin.declared_range();
    let head = metadata.get(crate::store::HISTORY_HEAD)?.map(|head| head.value());
    if head.is_some_and(|head| *range.blocks().end() <= head) {
        return Ok(None);
    }
    let newest = newest_of(pin)?;
    let state = store.core().state.begin_write()?;
    applied(
        &mut crate::state::flat::Tables::open(&state)?,
        pin.kind(),
        *range.blocks().start(),
        store.chain().blocks_per_file(),
        &newest,
    )?;
    // reason: only main and child rows reach the state database, so only their ranges advance
    // the block it names as applied.
    if let (
        Kind::Storage(file::Storage::Changes(Entry::Main(_) | Entry::Child(_))),
        file::Range::Changes(blocks),
    ) = (pin.kind(), range)
    {
        advance_applied(store, &state, *blocks.end())?;
    }
    crate::sync::commit(state, &store.core().state_writes)?;
    Ok(Some(Arc::new(crate::store::view::View::try_new(&store.core().state)?)))
}

/// Drops the key index of a range the test store applied, as its close does.
fn released_index(next: &mut crate::store::Published, range: &file::Range, blocks_per_file: u32) {
    if let file::Range::Changes(blocks) = range
        && next.view.applied >= *blocks.end()
    {
        let _ = next.indexes.remove(&(*blocks.start() / blocks_per_file * blocks_per_file));
    }
}

/// The changes of a storage range the store holds, opened from its pinned file.
fn opened(pin: crate::pin::Pin<'static>, kind: &Kind) -> Result<Option<Changes>, StoreError> {
    match kind {
        Kind::Storage(_) => Changes::open(pin).map(Some),
        Kind::Chain(_) => Ok(None),
    }
}

/// Copies one already closed source region's packed file and publishes its catalogue record.
pub fn copy_test(
    source: &Arc<Store>,
    target: &Arc<Store>,
    kind: &Kind,
    from: u32,
    budget: &Arc<Budget>,
) -> Result<Option<Changes>, StoreError> {
    let pin = source.pin(kind, from)?;
    record_test(target, kind, from, &mut pin.reader()?, budget)
}

/// Publishes a packed fixture's selected region without regenerating its bytes.
pub fn record_test<R: std::io::Read>(
    target: &Arc<Store>,
    kind: &Kind,
    from: u32,
    input: &mut R,
    budget: &Arc<Budget>,
) -> Result<Option<Changes>, StoreError> {
    let pending = target.pending()?;
    let mut temporary =
        NamedTempFile::new_in(pending.path()).map_err(crate::error::access(pending.path()))?;
    let _ = std::io::copy(input, &mut temporary).map_err(StoreError::Write)?;
    written(target, temporary, budget, kind, from)?.record()
}

/// Publishes a range written from a committed test store.
pub fn write_test(
    source: &Arc<Store>,
    target: &Arc<Store>,
    kind: &Kind,
    range: &file::Range,
    budget: &Arc<Budget>,
) -> Result<Option<Changes>, StoreError> {
    produce(source, target, kind, range, budget)?.record()
}

pub(crate) fn produce(
    source: &Arc<Store>,
    target: &Arc<Store>,
    kind: &Kind,
    range: &file::Range,
    budget: &Arc<Budget>,
) -> Result<Pending, StoreError> {
    let pending = target.core().directory.join("pending");
    std::fs::create_dir_all(&pending).map_err(crate::error::access(&pending))?;
    let mut temporary = NamedTempFile::new_in(&pending).map_err(crate::error::access(&pending))?;
    let from = *range.blocks().start();
    let read = source.core().db.begin_read()?;
    let exact = read
        .open_table(crate::store::FILES)?
        .get((kind.clone(), from))?
        .is_some_and(|record| record.value().range == *range);
    drop(read);
    if exact {
        let pin = source.pin(kind, from)?;
        let _ = std::io::copy(&mut pin.reader()?, &mut temporary).map_err(StoreError::Write)?;
    } else {
        let state = match (kind, range) {
            (Kind::Storage(file::Storage::Snapshot(_)), file::Range::Snapshot(point)) => {
                state_at(source, *point)?
            }
            (Kind::Storage(file::Storage::Changes(Entry::Extrinsics)), file::Range::Changes(_)) => {
                source.state()?
            }
            _ => return Err(StoreError::MissingHistory { block: from }),
        };
        let written = crate::close::write(
            source,
            &state,
            crate::close::Region { kind, rows: None },
            range.clone(),
            None,
            temporary.as_file_mut(),
        )?;
        if written.is_none() {
            return Err(StoreError::MissingHistory { block: from });
        }
    }
    written(target, temporary, budget, kind, from)
}

/// Writes the rows of a hand-crafted packed fixture and publishes it through closing.
pub fn record_rows(
    store: &Arc<Store>,
    kind: &Kind,
    range: &file::Range,
    rows: &[file::Row],
    budget: &Arc<Budget>,
) -> Result<Option<Changes>, StoreError> {
    let pending = store.pending()?;
    let mut temporary =
        NamedTempFile::new_in(pending.path()).map_err(crate::error::access(pending.path()))?;
    let _ = file::write_test(
        temporary.as_file_mut(),
        pending.path(),
        store.chain(),
        kind,
        range,
        rows,
        budget.limit(),
    )?;
    written(store, temporary, budget, kind, *range.blocks().start())?.record()
}

/// The state of the test source after `block`.
fn state_at(source: &Arc<Store>, block: u32) -> Result<crate::BlockTrie, StoreError> {
    let Some(hash) = sp_blockchain::HeaderBackend::hash(&**source, block)? else {
        return Err(StoreError::MissingHeader { block });
    };
    sc_client_api::Backend::state_at(
        &**source,
        hash,
        sc_client_api::backend::TrieCacheContext::Untrusted,
    )
    .map_err(StoreError::from)
}

/// Names `end` as the last block applied to the flat rows where it is later than the one named.
fn advance_applied(
    store: &Store,
    state: &redb::WriteTransaction,
    end: u32,
) -> Result<(), StoreError> {
    let mut applied = state.open_table(crate::store::view::APPLIED)?;
    let last = applied.get(())?.map(|row| row.value().0);
    if last.is_none_or(|last| last < end) {
        let published = store.core().published.load();
        let blocks = published.read.open_table(crate::block::BLOCKS)?;
        let tables =
            crate::finality::HeaderTables { blocks: &blocks, published: &published.published };
        let head = published.published.committed.map(|head| head.number());
        let Some(row) = crate::finality::header(store, tables, end, head)? else {
            return Err(StoreError::MissingHeader { block: end });
        };
        let _ = applied.insert((), (end, row.header.hash().0))?;
    }
    Ok(())
}

/// Constructs publication inputs from the test store's own writer output, without foreign verification.
pub(crate) fn written(
    store: &Arc<Store>,
    mut temporary: NamedTempFile,
    budget: &Arc<Budget>,
    source: &Kind,
    from: u32,
) -> Result<Pending, StoreError> {
    std::io::Seek::rewind(temporary.as_file_mut()).map_err(StoreError::Read)?;
    let file = File::import(temporary.as_file_mut()).map_err(StoreError::Read)?;
    let mut charge = budget.charge(0)?;
    let (mut reader, (kind, range, footer)) = file::testing::native_at(
        temporary.as_file().try_clone().map_err(crate::error::access(temporary.path()))?,
        &file,
        &store.chain().genesis_hash(),
        &mut charge,
        store.chain().blocks_per_file(),
        Some((source, from)),
    )?;
    let mut counts = crate::close::snapshot::Counts::new();
    if matches!(kind, Kind::Storage(_)) {
        reader.logical_counts(|block, rows| count(&mut counts, block, rows))?;
    }
    let record = crate::close::file_record(
        &kind,
        range,
        &file::raw::Claim { file, footer_crc: footer },
        &counts,
    )?;
    Ok(Pending { store: Arc::clone(store), temporary, kind, record })
}

/// Adds `rows` logical rows to `block`'s count.
pub(crate) fn count(
    counts: &mut crate::close::snapshot::Counts,
    block: u32,
    rows: u32,
) -> Result<(), StoreError> {
    let count = counts.entry(block).or_insert(0);
    *count = count.checked_add(rows).ok_or(StoreError::CountOverflow)?;
    Ok(())
}

/// The newest versions of a main or child storage file's keys.
fn newest_of(pin: &crate::pin::Pin<'_>) -> Result<Newest, StoreError> {
    let mut newest = Newest::new();
    if matches!(
        pin.kind(),
        Kind::Storage(
            file::Storage::Changes(Entry::Main(_) | Entry::Child(_))
                | file::Storage::Snapshot(Entry::Main(_) | Entry::Child(_)),
        )
    ) {
        let domain = file::domain(pin.kind(), pin.declared_range());
        let mut rows = file::raw::paged::rows::KeyRows::new(pin.sized()?, domain.blocks(), None);
        while let Some(required) = rows.required()? {
            for row in rows.read(required)?.into_iter().flatten() {
                newer(&mut newest, &row)?;
            }
        }
    }
    Ok(newest)
}

/// The identities one kept source of a `RuntimeCode` key holds.
pub(crate) enum Sourced<I> {
    /// Each version a changes file or segment holds by block.
    Versions(Vec<(u32, Option<I>)>),
    /// A snapshot's value at its first block.
    Snapshot { from: u32, identity: Option<I> },
}

/// Streams the versions of `key`, which names `F::KEY` in `rows`, once, deriving each value's
/// identity once; a snapshot at `snapshot` holds its value there, or the key's absence where it
/// has no row.
pub(crate) fn sourced<F: crate::code::history::Family>(
    mut rows: file::raw::paged::rows::KeyRows<'_>,
    key: Vec<u8>,
    snapshot: Option<u32>,
) -> Result<Sourced<F::Identity>, StoreError> {
    rows.seek_versions(key);
    let mut identities = Vec::new();
    while let Some(required) = rows.required()? {
        for row in rows.read(required)?.into_iter().flatten() {
            let identity = file::storage(row.payload())?
                .and_then(|StorageBytes { hashed: _, bytes }| F::identity(bytes));
            identities.push((row.block, identity));
        }
    }
    Ok(match snapshot {
        Some(from) => Sourced::Snapshot {
            from,
            identity: identities.pop().and_then(|(_, identity)| identity),
        },
        None => Sourced::Versions(identities),
    })
}

/// Records a kept source's identities: each version, and a snapshot's value at its block,
/// absence included. Sources published in any order record the same rows.
pub(crate) fn publish<F: crate::code::history::Family>(
    table: &mut crate::code::history::Table<'_, F>,
    sourced: Sourced<F::Identity>,
) -> Result<(), StoreError> {
    match sourced {
        Sourced::Versions(identities) => {
            for (block, identity) in identities {
                crate::code::history::record::<F>(table, block, identity)?;
            }
        }
        Sourced::Snapshot { from, identity } => {
            crate::code::history::record::<F>(table, from, identity)?
        }
    }
    Ok(())
}

/// Seeds an identity whose source was copied without importing its blocks into this store.
fn publish_identity<F: crate::code::history::Family>(
    transaction: &redb::WriteTransaction,
    pin: &crate::pin::Pin<'_>,
) -> Result<(), StoreError> {
    let key = F::KEY;
    let entry = Entry::Main(Entry::of(key).into_owned());
    let kind = pin.kind();
    match kind {
        Kind::Storage(file::Storage::Changes(found) | file::Storage::Snapshot(found))
            if *found == entry => {}
        Kind::Storage(_) | Kind::Chain(_) => return Ok(()),
    }
    let domain = file::domain(kind, pin.declared_range());
    let rows = file::raw::paged::rows::KeyRows::new(pin.sized()?, domain.blocks(), None);
    let snapshot = match pin.declared_range() {
        file::Range::Snapshot(from) => Some(*from),
        file::Range::Changes(_) | file::Range::Segment(_) => None,
    };
    let identities = sourced::<F>(rows, Vec::from(key), snapshot)?;
    publish::<F>(&mut transaction.open_table(F::TABLE)?, identities)
}

/// Writes each key's newest version in a file no close applied to its flat row, as the range's
/// close would have: a changes file's version where it is newer than the row's, with the file's
/// range among the key's ranges; a snapshot's value where the key has no row.
pub(crate) fn applied(
    tables: &mut crate::state::flat::Tables<'_>,
    kind: &Kind,
    from: u32,
    blocks_per_file: u32,
    newest: &Newest,
) -> Result<(), StoreError> {
    let crate::state::flat::Tables { main: state, children } = tables;
    let (changes, entry) = match kind {
        Kind::Storage(file::Storage::Changes(entry)) => (true, entry),
        Kind::Storage(file::Storage::Snapshot(entry)) => (false, entry),
        Kind::Chain(_) => return Ok(()),
    };
    let child = match entry {
        Entry::Child(child) => Some(
            [sp_storage::well_known_keys::DEFAULT_CHILD_STORAGE_KEY_PREFIX, child.as_ref()]
                .concat(),
        ),
        Entry::Main(_) | Entry::Extrinsics | Entry::Index(_) => None,
    };
    let range = from / blocks_per_file;
    for (key, block, value) in newest {
        let value = value.as_ref().map(|StorageBytes { hashed, bytes: value }| StorageBytes {
            hashed: *hashed,
            bytes: value.as_slice(),
        });
        match &child {
            None => {
                apply(state, &key.as_slice(), &Version { changes, block: *block, value }, range)?
            }
            Some(child) => apply(
                children,
                &(child.as_slice(), key.as_slice()),
                &Version { changes, block: *block, value },
                range,
            )?,
        }
    }
    Ok(())
}

/// A key's newest version in a written file.
#[derive(Clone, Copy)]
struct Version<'value> {
    /// Whether the version comes from a changes file rather than a snapshot.
    pub changes: bool,
    /// The block of the version.
    pub block: u32,
    /// The value, or the deletion.
    pub value: Option<StorageBytes<&'value [u8]>>,
}

/// Applies one key's newest version to its row; see [`applied`].
fn apply<K: redb::Key + 'static>(
    trie: &mut crate::state::flat::Trie<'_, K>,
    key: &K::SelfType<'_>,
    version: &Version<'_>,
    range: u32,
) -> Result<(), StoreError> {
    let Version { changes, block, value } = *version;
    let held = match trie.head.get(key)? {
        Some(row) => Some(row.value().history.block),
        None => trie.graves.get(key)?.map(|grave| grave.value().block),
    };
    match (changes, held, value) {
        (true, Some(held), _) if held >= block => {
            crate::state::flat::testing::remember(trie, key, range)
        }
        (true, _, value) => {
            crate::state::flat::write(trie, key, value.as_ref(), block, range).map(drop)
        }
        (false, Some(_), _) => Ok(()),
        (false, None, Some(value)) => {
            crate::state::flat::import(trie, key, &value, block).map(drop)
        }
        (false, None, None) => {
            let _ = trie.graves.insert(key, crate::state::flat::History::at(block))?;
            Ok(())
        }
    }
}
