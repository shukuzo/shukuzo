//! Read-only store admission under the lock that opening and recovery keep.

use core::fmt;
use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::io::ErrorKind;
use std::path::{Path, PathBuf};

use parity_scale_codec::{Decode as _, DecodeAll as _};
use rustix::fs::OFlags;
use shukuzo_core::merkle::Entry;
use sp_core::H256;

use redb::{
    ReadTransaction, ReadableDatabase as _, ReadableTable as _, TableDefinition, TableHandle as _,
};

use crate::StoreError;
use crate::chain::Persisted;
use crate::file::{self, Kind, Range, Storage};
use crate::import::index::identity::{self, Interpretation};
use crate::pruning::Pruning;
use crate::state::flat;
use crate::store::block_times::BlockTimeOrder;
use crate::store::{
    CHAIN, DRAINED, FLAT_ROWS, KEY_LOOKUP, Lock, METADATA, PRUNING, RAW_FILES, RAW_PENDING,
    RAW_REPLAY_FILES, STORE_ID, Stored, builder, catalogue_record, database, lock, named,
    open_state_tables, regular, require_tables, resume, view,
};

pub(crate) const CREATING: &str = "creating-v3";

/// The published Index revision whose records a writable open retires.
const LEGACY_INDEX_VERSION: u8 = 1;

/// A store inspected before opening it for writing.
///
/// The existing directory stays locked until the store takes ownership. An absent path is
/// inspected under its new lock when created, and refused if it then holds anything.
pub struct Admission {
    directory: PathBuf,
    source: Source,
}

pub(crate) enum Source {
    Absent,
    Fresh(Lock),
    /// A creation that published its state and stopped before naming its staged main, admitted
    /// as an existing store whose main is the staged one.
    Unnamed {
        lock: Lock,
        admitted: Box<Existing>,
    },
    Existing {
        lock: Lock,
        admitted: Box<Existing>,
    },
}

pub(crate) struct Existing {
    pub read: ReadTransaction,
    pub chain: Persisted,
    pub pruning: Pruning,
    /// The first block of each recorded generation drained after the applied range, whose node
    /// file recovery loads.
    pub generations: BTreeSet<u32>,
}

const _: () = assert!(
    size_of::<Existing>()
        == (size_of::<ReadTransaction>()
            + size_of::<Persisted>()
            + size_of::<Pruning>()
            + size_of::<BTreeSet<u32>>())
        .next_multiple_of(align_of::<Existing>()),
    "an admitted store is its read, chain identity, pruning and generations",
);

/// Which committed roots an inspection reads in a database whose last session did not end
/// cleanly.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Roots {
    /// The roots a writable open would recover.
    Opening,
    /// The roots an integrity check would select, with every checksum verified.
    Verified,
}

impl fmt::Debug for Admission {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Admission")
            .field("directory", &self.directory)
            .field("exists", &self.exists())
            .finish()
    }
}

impl Admission {
    /// Whether an admitted store has already published its databases.
    pub fn exists(&self) -> bool {
        matches!(self.source, Source::Existing { lock: _, admitted: _ })
    }

    /// Whether an admitted store has published a finalized head, the one its open starts from.
    ///
    /// # Errors
    ///
    /// The read of the head record in the admitted databases.
    pub fn has_head(&self) -> Result<bool, StoreError> {
        match &self.source {
            Source::Existing { lock: _, admitted } => Ok(resume(&admitted.read)?.is_some()),
            Source::Absent | Source::Fresh(_) | Source::Unnamed { lock: _, admitted: _ } => {
                Ok(false)
            }
        }
    }

    /// Refuses `requested` where the admitted store records a pruning its open would not change
    /// to it; a store not yet made takes any.
    ///
    /// # Errors
    ///
    /// [`StoreError::PruningMismatch`].
    pub fn check_pruning(&self, requested: crate::pruning::Request) -> Result<(), StoreError> {
        match &self.source {
            Source::Existing { lock: _, admitted } | Source::Unnamed { lock: _, admitted } => {
                requested.admit(&admitted.pruning).map(drop)
            }
            Source::Absent | Source::Fresh(_) => Ok(()),
        }
    }

    /// Accepts the inputs of a creating open of the admitted store, its runtime `overrides`, its
    /// pools and its descriptor budget, making and changing nothing.
    ///
    /// # Errors
    ///
    /// An override that does not compile or repeats a spec version, one pool given as both, and
    /// more pool threads than the merges' share of the descriptors lets merge at once.
    pub fn accept<'open>(
        self,
        chain: crate::chain::Request,
        overrides: Vec<Vec<u8>>,
        pruning: crate::pruning::Request,
        resources: crate::Resources,
        registry: Option<&'open substrate_prometheus_endpoint::Registry>,
        randomness: &'open crate::Randomness,
    ) -> Result<crate::Accepted<'open>, StoreError> {
        let mode = crate::store::OpenMode::Create { pruning, registry, randomness };
        let share = crate::store::MERGE_DESCRIPTORS;
        crate::Store::accepted(self, chain, overrides, resources, &mode, share)
    }

    pub(crate) fn create_directory(
        self,
        cache_bytes: u64,
        writes: &crate::metrics::Writes,
    ) -> Result<Self, StoreError> {
        match self.source {
            Source::Absent => {}
            // reason: a directory found empty or holding an unfinished creation may be one whose
            // name never became durable, so its parent is synchronized before a store is made in
            // it.
            Source::Fresh(_) => {
                synced_parent(&self.directory, writes);
                return Ok(self);
            }
            Source::Unnamed { lock: _, admitted: _ }
            | Source::Existing { lock: _, admitted: _ } => {
                return Ok(self);
            }
        }
        // reason: the store makes only its own directory, in a parent the caller made; one
        // another creator made since inspection is taken as found and checked below.
        match fs::DirBuilder::new().create(&self.directory) {
            Ok(()) => {}
            Err(error) if error.kind() == ErrorKind::AlreadyExists => {}
            Err(error) => return Err(StoreError::Create(error)),
        }
        let locked = crate::Store::admit_directory(&self.directory, cache_bytes)
            .map_err(|error| creating(&self.directory, error))?;
        // reason: the caller chose its new store for an absent path; a store or an unfinished
        // creation another process left there since is not the one it chose.
        if !matches!(locked.source, Source::Fresh(_))
            || fs::read_dir(&locked.directory).map_err(StoreError::Inspect)?.next().is_some()
        {
            return Err(StoreError::Create(std::io::Error::from(rustix::io::Errno::EXIST)));
        }
        // reason: whoever made the directory, this creator or one that stopped, the name is
        // durable only when its parent is synchronized.
        synced_parent(&locked.directory, writes);
        Ok(locked)
    }

    /// The admitted directory and what it holds.
    /// Whether the open creates the store: its directory holds nothing an earlier run kept.
    pub(crate) const fn fresh(&self) -> bool {
        matches!(self.source, Source::Fresh(_))
    }

    pub(crate) fn into_parts(self) -> (PathBuf, Source) {
        (self.directory, self.source)
    }

    pub(crate) fn inspect(path: &Path, cache_bytes: u64, roots: Roots) -> Result<Self, StoreError> {
        let (directory, held) = match lock(path) {
            Ok(locked) => locked,
            Err(StoreError::MissingStore) => {
                return Ok(Self { directory: path.to_path_buf(), source: Source::Absent });
            }
            Err(error) => return Err(error),
        };
        let main = database(&directory);
        let source = if present(&main)? {
            Source::Existing {
                lock: held,
                admitted: Box::new(existing(&directory, &main, cache_bytes, roots)?),
            }
        } else if incomplete(&directory)? {
            let staged = database(&directory.join("pending"));
            Source::Unnamed {
                lock: held,
                admitted: Box::new(existing(&directory, &staged, cache_bytes, roots)?),
            }
        } else {
            Source::Fresh(held)
        };
        Ok(Self { directory, source })
    }
}

/// The error a creating open reports for `error`, from inspecting the path `path` it was given:
/// a path that names something other than a directory is one its creation finds taken, while an
/// owned name inside a directory keeps its own refusal.
pub(crate) fn creating(path: &Path, error: StoreError) -> StoreError {
    let not_directory = matches!(
        &error,
        StoreError::Open(source)
            if source.raw_os_error() == Some(rustix::io::Errno::NOTDIR.raw_os_error())
    );
    if not_directory && fs::metadata(path).is_ok_and(|metadata| !metadata.is_dir()) {
        StoreError::Create(std::io::Error::from(rustix::io::Errno::EXIST))
    } else {
        error
    }
}

/// Whether a directory entry is at `path`, whatever its type; a link is not followed.
pub(crate) fn present(path: &Path) -> Result<bool, StoreError> {
    Ok(entry_metadata(path)?.is_some())
}

/// The metadata of the directory entry at `path`, a link not followed, or none where there is
/// no entry.
fn entry_metadata(path: &Path) -> Result<Option<fs::Metadata>, StoreError> {
    match fs::symlink_metadata(path) {
        Ok(metadata) => Ok(Some(metadata)),
        Err(error) if error.kind() == ErrorKind::NotFound => Ok(None),
        Err(error) => Err(StoreError::Inspect(error)),
    }
}

/// Synchronizes the parent of the store directory `directory`, which names it.
fn synced_parent(directory: &Path, writes: &crate::metrics::Writes) {
    if let Some(parent) = directory.parent() {
        crate::sync::directory(writes.effects, parent);
        writes.directory_syncs.inc();
    }
}

fn existing(
    directory: &Path,
    main: &Path,
    cache_bytes: u64,
    roots: Roots,
) -> Result<Existing, StoreError> {
    owned_directories(directory)?;
    let read = read(main, cache_bytes, roots)?;
    require_tables(&read)?;
    crate::finality::check_consensus_versions(&read)?;
    let chain = kept_chain(&read)?;
    let pruning = kept_pruning(&read)?;
    let state = self::read(&directory.join(view::FILE), cache_bytes, roots)?;
    open_state_tables(&state)?;
    state_identity(&read, &state)?;
    flat_rows(&read, &state)?;
    let applied = check_applied(&read, &state)?;
    let generations = kept_files(directory, &read, &chain, applied.unwrap_or(0))?;
    if let Some(block) = applied {
        check_close_frontier(&read, block, chain.blocks_per_file())?;
    }
    crate::execution::admit_directory(directory, roots)?;
    Ok(Existing { read, chain, pruning, generations })
}

/// The subdirectories a store owns, each a directory of its own wherever it exists, so that
/// enumerating or removing their entries stays inside the store. Any other file at one of these
/// names does not open as the directory it names.
const OWNED: [&str; 3] = [crate::nodes::file::DIRECTORY, "pending", "executions"];

fn owned_directories(directory: &Path) -> Result<(), StoreError> {
    for name in OWNED {
        match fs::symlink_metadata(directory.join(name)) {
            Ok(metadata) if metadata.is_dir() => {}
            Ok(_) => return Err(StoreError::Open(std::io::Error::from(rustix::io::Errno::NOTDIR))),
            Err(error) if error.kind() == ErrorKind::NotFound => {}
            Err(error) => return Err(StoreError::Inspect(error)),
        }
    }
    Ok(())
}

fn kept_pruning(read: &ReadTransaction) -> Result<Pruning, StoreError> {
    let table = read.open_table(PRUNING)?;
    let Some(row) = table.get(0)? else { return Err(StoreError::MissingRecord) };
    Pruning::decode(row.value())
}

fn kept_chain(read: &ReadTransaction) -> Result<Persisted, StoreError> {
    let table = read.open_table(CHAIN)?;
    let Some(row) = table.get(0)? else { return Err(StoreError::MissingRecord) };
    Persisted::read(row.value())
}

fn state_identity(chain: &ReadTransaction, state: &ReadTransaction) -> Result<(), StoreError> {
    let chain_id = chain.open_table(STORE_ID)?.get(())?.map(|row| row.value());
    let state_id = state.open_table(STORE_ID)?.get(())?.map(|row| row.value());
    match (chain_id, state_id) {
        (Some(chain_id), Some(state_id)) if chain_id == state_id => Ok(()),
        (Some(_), Some(_)) => Err(StoreError::RecordMismatch),
        (None, _) | (_, None) => Err(StoreError::MissingRecord),
    }
}

fn flat_rows(chain: &ReadTransaction, state: &ReadTransaction) -> Result<(), StoreError> {
    let revision = chain.open_table(METADATA)?.get(FLAT_ROWS)?.map(|row| row.value());
    if revision != Some(flat::VERSION) {
        return Err(StoreError::UnsupportedFlatRevision { found: revision });
    }
    // reason: the open upgrades a flat state of the earlier layout, checking each row it moves.
    if view::layout(state)? == Some(flat::upgrade::FROM) {
        return Ok(());
    }
    check_flat(state, flat::MAIN.head, flat::admit_head)?;
    check_flat(state, flat::MAIN.graves, flat::admit_grave)?;
    check_flat(state, flat::CHILDREN.head, flat::admit_head)?;
    check_flat(state, flat::CHILDREN.graves, flat::admit_grave)
}

fn check_flat<K: redb::Key + 'static, V: redb::Value + 'static>(
    state: &ReadTransaction,
    table: TableDefinition<'_, K, V>,
    admit: fn(&[u8]) -> Result<(), StoreError>,
) -> Result<(), StoreError> {
    let rows = state.open_table(TableDefinition::<K, Stored<V>>::new(table.name()))?;
    for row in rows.iter()? {
        let (_, row) = row?;
        admit(row.value())?;
    }
    Ok(())
}

/// Before the chain has any state, its companion can hold an unrecorded state import.
fn check_applied(
    chain: &ReadTransaction,
    state: &ReadTransaction,
) -> Result<Option<u32>, StoreError> {
    let drained = chain.open_table(DRAINED)?.get(())?.map(|row| row.value().0);
    let head = resume(chain)?;
    let frontier = state.open_table(view::APPLIED)?.get(())?.map(|row| row.value());
    let (Some(drained), Some(head), Some((number, hash))) = (drained, head, frontier) else {
        if drained.is_none() && head.is_none() {
            return Ok(None);
        }
        return Err(StoreError::RecordMismatch);
    };
    if number > drained || drained > head.0 {
        return Err(StoreError::RecordMismatch);
    }
    let canonical = if number == head.0 {
        head.1 == hash
    } else {
        chain.open_table(KEY_LOOKUP)?.get(hash)?.is_some_and(|row| row.value() == number)
    };
    if !canonical {
        return Err(StoreError::RecordMismatch);
    }
    Ok(Some(number))
}

/// The applied block can be one interrupted close ahead of the chain's closing frontier.
fn check_close_frontier(
    chain: &ReadTransaction,
    number: u32,
    blocks_per_file: u32,
) -> Result<(), StoreError> {
    let flat = crate::close::start(chain, blocks_per_file)?.ok_or(StoreError::RecordMismatch)?;
    if number == flat.flat()
        || crate::close::unclosed(chain, blocks_per_file)?
            .is_some_and(|range| *range.end() == number)
    {
        return Ok(());
    }
    Err(StoreError::RecordMismatch)
}

fn kept_files(
    directory: &Path,
    read: &ReadTransaction,
    chain: &Persisted,
    applied: u32,
) -> Result<BTreeSet<u32>, StoreError> {
    let mut packed = BTreeMap::new();
    let mut journals = BTreeMap::new();
    let drained = match read.open_table(DRAINED)?.get(())? {
        Some(row) => row.value().0,
        None => 0,
    };
    for table in [RAW_FILES, RAW_PENDING] {
        let files = read.open_table(table)?;
        for row in files.iter()? {
            let (key, record) = row?;
            let (encoded, first) = key.value();
            let (kind, revision) = catalogue_kind(encoded)?;
            // reason: a writable open retires an earlier revision's records before anything
            // reads them, so admission reads none of them.
            if revision == Some(LEGACY_INDEX_VERSION) {
                continue;
            }
            let file::RecordOf { file, range, crc, mut writes } = catalogue_record(record.value())?;
            let _ = file::LogicalWrites::decode_all(&mut writes)?;
            if range.blocks().is_empty() {
                return Err(StoreError::InvalidExtent);
            }
            let region = file::domain(&kind, &range);
            let binding = match revision {
                Some(_) => admit_binding(
                    directory,
                    &file,
                    crc,
                    chain,
                    Some(&(file::packed::RegionKey::of(&kind, &range), region)),
                )?,
                None => packed_binding(directory, &mut packed, &file, crc, chain)?,
            };
            let physical = binding.domain();
            let covered = physical.first <= region.first && region.last <= physical.last;
            if binding.kind != file::packed::Kind::of(&kind)
                || !covered
                || *range.blocks().start() != first
            {
                return Err(StoreError::MalformedFile { file });
            }
            let journal =
                table.name() == RAW_FILES.name() && kind == Kind::Chain(file::Chain::Merkle);
            let unapplied = applied < first && first <= drained;
            if journal
                && unapplied
                && let Range::Segment(blocks) = range
            {
                let _ = journals.insert(first, *blocks.end());
            }
        }
    }
    for row in read.open_table(RAW_REPLAY_FILES)?.iter()? {
        let (key, _) = row?;
        let (encoded, _) = key.value();
        let _ = catalogue_kind(encoded)?;
    }
    node_files(directory, journals, applied, drained)
}

struct AdmittedBinding {
    file: file::File,
    crc: u32,
    binding: file::packed::Binding,
}

fn packed_binding(
    directory: &Path,
    packed: &mut BTreeMap<H256, AdmittedBinding>,
    file: &file::File,
    crc: u32,
    chain: &Persisted,
) -> Result<file::packed::Binding, StoreError> {
    use std::collections::btree_map::Entry;

    let admitted = match packed.entry(file.hash()) {
        Entry::Occupied(entry) => entry.into_mut(),
        Entry::Vacant(entry) => {
            let binding = admit_binding(directory, file, crc, chain, None)?;
            entry.insert(AdmittedBinding { file: *file, crc, binding })
        }
    };
    if admitted.file != *file || admitted.crc != crc {
        return Err(StoreError::RecordMismatch);
    }
    Ok(admitted.binding.clone())
}

fn admit_binding(
    directory: &Path,
    file: &file::File,
    crc: u32,
    chain: &Persisted,
    index: Option<&(file::packed::RegionKey, file::Domain)>,
) -> Result<file::packed::Binding, StoreError> {
    let input = match regular(&directory.join(file.name()), OFlags::RDONLY) {
        Ok(Some((input, _))) => input,
        Ok(None) => return Err(StoreError::MalformedFile { file: *file }),
        Err(StoreError::Open(error)) if error.kind() == ErrorKind::NotFound => {
            return Err(StoreError::MissingFile { file: *file });
        }
        Err(error) => return Err(error),
    };
    file::packed::Directory::admit(
        &input,
        file,
        crc,
        chain.genesis(),
        chain.blocks_per_file(),
        index,
    )
    .map_err(|error| file::raw::local_error(file, None, error))
}

/// The recorded generations drained after the applied block, each beginning where the one
/// before it ended, whose node files are checked.
fn node_files(
    directory: &Path,
    journals: BTreeMap<u32, u32>,
    applied: u32,
    drained: u32,
) -> Result<BTreeSet<u32>, StoreError> {
    let mut before = applied;
    let mut generations = BTreeSet::new();
    for (first, end) in journals {
        if before.checked_add(1) != Some(first) || end < first || end > drained {
            return Err(StoreError::RecordMismatch);
        }
        crate::nodes::file::admit(directory, first)?;
        let _ = generations.insert(first);
        before = end;
    }
    if before < drained {
        return Err(StoreError::RecordMismatch);
    }
    node_names(directory, &generations, applied, drained)?;
    Ok(generations)
}

/// Every name in the node directory is a recorded generation recovery loads, or one it removes:
/// a generation outside the unapplied blocks, which closing applied or no drain recorded, or a
/// writer's temporary. Any other name is refused before recovery.
fn node_names(
    directory: &Path,
    generations: &BTreeSet<u32>,
    applied: u32,
    drained: u32,
) -> Result<(), StoreError> {
    let entries = match fs::read_dir(directory.join(crate::nodes::file::DIRECTORY)) {
        Ok(entries) => entries,
        Err(error) if error.kind() == ErrorKind::NotFound => return Ok(()),
        Err(error) => return Err(StoreError::Inspect(error)),
    };
    for entry in entries {
        let entry = entry.map_err(StoreError::Inspect)?;
        if !entry.metadata().map_err(StoreError::Inspect)?.is_file() {
            return Err(unexpected(&entry));
        }
        let name = entry.file_name();
        match name.to_str().and_then(crate::nodes::file::generation) {
            Some(first) if applied < first && first <= drained => {
                if !generations.contains(&first) {
                    return Err(unexpected(&entry));
                }
            }
            Some(_) => {}
            None if crate::nodes::file::temporary(&name) => {}
            None => return Err(unexpected(&entry)),
        }
    }
    Ok(())
}

/// The kind a catalogue names, including the revision of a derived Index record.
fn catalogue_kind(encoded: &[u8]) -> Result<(Kind, Option<u8>), StoreError> {
    let mut input = encoded;
    if matches!(input.first(), Some(0 | 1)) {
        let storage = Storage::decode(&mut input)?;
        let (Storage::Changes(entry) | Storage::Snapshot(entry)) = &storage;
        if matches!(entry, Entry::Index(_)) {
            let revision = u8::decode_all(&mut input)?;
            match revision {
                LEGACY_INDEX_VERSION => {}
                file::INDEX_VERSION => {
                    let _ = identity::decode(entry)?;
                }
                _ => {
                    return Err(StoreError::UnsupportedArtifactVersion {
                        artifact: crate::error::VersionedArtifact::IndexKind,
                        found: Some(u32::from(revision)),
                        expected: u32::from(file::INDEX_VERSION),
                    });
                }
            }
            return Ok((Kind::Storage(storage), Some(revision)));
        }
    }
    Ok((Kind::decode_all(&mut &*encoded)?, None))
}

fn obsolete(encoded: &[u8], interpretation: &Interpretation) -> Result<bool, StoreError> {
    let (kind, revision) = catalogue_kind(encoded)?;
    let Some(revision) = revision else { return Ok(false) };
    let Kind::Storage(Storage::Changes(entry) | Storage::Snapshot(entry)) = kind else {
        unreachable!("only a derived storage kind names a revision")
    };
    Ok(revision == LEGACY_INDEX_VERSION || !interpretation.accepts(&entry)?)
}

/// Retires derived indexes and timestamp checks that this open cannot reuse.
pub(crate) fn retire_derived_records(
    db: &redb::Database,
    interpretation: &Interpretation,
    writes: &crate::metrics::Writes,
) -> Result<(), StoreError> {
    let write = db.begin_write()?;
    let files = retire_from(&write, RAW_FILES, interpretation)?;
    let pending = retire_from(&write, RAW_PENDING, interpretation)?;
    let replay = retire_from(&write, RAW_REPLAY_FILES, interpretation)?;
    let indexes = files || pending || replay;
    let mut metadata = write.open_table(METADATA)?;
    let times = BlockTimeOrder::retire(&mut metadata, interpretation)?;
    if indexes {
        crate::store::files_changed(
            &mut metadata,
            &mut write.open_table(crate::store::CATALOGUE_REVISION)?,
        )?;
    }
    drop(metadata);
    if indexes || times {
        crate::sync::commit(write, writes)?;
    }
    Ok(())
}

fn retire_from<V: redb::Value + 'static>(
    write: &redb::WriteTransaction,
    table: TableDefinition<'_, (Stored<Kind>, u32), V>,
    interpretation: &Interpretation,
) -> Result<bool, StoreError> {
    let mut table = write.open_table(table)?;
    let mut refusal = None;
    let mut changed = false;
    for row in table.extract_if(|(encoded, _), _| match obsolete(encoded, interpretation) {
        Ok(remove) => remove,
        Err(error) => {
            refusal = Some(error);
            false
        }
    })? {
        let _ = row?;
        changed = true;
    }
    match refusal {
        Some(error) => Err(error),
        None => Ok(changed),
    }
}

/// The refusal of `entry`, a name the node directory's format does not declare.
fn unexpected(entry: &fs::DirEntry) -> StoreError {
    StoreError::UnexpectedEntry { name: named(&entry.path()) }
}

fn read(path: &Path, cache_bytes: u64, roots: Roots) -> Result<ReadTransaction, StoreError> {
    let metadata = match fs::symlink_metadata(path) {
        Ok(metadata) => metadata,
        Err(error) if error.kind() == ErrorKind::NotFound => {
            return Err(StoreError::MissingEntry { name: named(path) });
        }
        Err(error) => return Err(StoreError::Inspect(error)),
    };
    if !metadata.is_file() {
        return Err(StoreError::MistypedEntry { name: named(path) });
    }
    if metadata.len() == 0 {
        return Err(StoreError::StoreEmpty);
    }
    let (database, _) =
        builder(cache_bytes).open_read_only_with_recovery(path, roots == Roots::Verified)?;
    Ok(database.begin_read()?)
}

fn only(directory: &Path, directories: &[&str], files: &[&str]) -> Result<(), StoreError> {
    for entry in fs::read_dir(directory).map_err(StoreError::Inspect)? {
        let entry = entry.map_err(StoreError::Inspect)?;
        let name = entry.file_name();
        let metadata = entry.metadata().map_err(StoreError::Inspect)?;
        let allowed = if metadata.is_dir() {
            directories
        } else if metadata.is_file() {
            files
        } else {
            &[]
        };
        if !name.to_str().is_some_and(|name| allowed.contains(&name)) {
            let path = named(&entry.path());
            let declared = entry
                .file_name()
                .to_str()
                .is_some_and(|held| directories.contains(&held) || files.contains(&held));
            return Err(if declared {
                StoreError::MistypedEntry { name: path }
            } else {
                StoreError::UnexpectedEntry { name: path }
            });
        }
    }
    Ok(())
}

/// Whether the unfinished creation in `directory` published its state: only its synchronized
/// staged main can explain a published state without the main file, and the creation is finished
/// by naming that main. Without a published state, the creation's files are its own and
/// disposable.
fn incomplete(directory: &Path) -> Result<bool, StoreError> {
    owned_directories(directory)?;
    let pending = directory.join("pending");
    let published = directory.join(view::FILE);
    let has_pending = present(&pending)?;
    let state = entry_metadata(&published)?;
    let has_state = state.is_some();
    let intent = pending.join(CREATING);
    let creating = present(&intent)?;
    if state.is_some_and(|metadata| !metadata.is_file()) {
        return Err(StoreError::MistypedEntry { name: named(&published) });
    }
    // reason: a published state beside no main and no creation intent is a store that lost its
    // main database, whatever else the directory holds.
    if has_state && !creating {
        return Err(StoreError::MissingEntry { name: named(&database(directory)) });
    }
    only(directory, &["pending"], &[view::FILE])?;
    if !creating {
        if has_pending {
            only(&pending, &[], &[])?;
        }
        return Ok(false);
    }
    only(&pending, &[CREATING], &["store.redb", view::FILE])?;
    only(&intent, &[], &[])?;
    if !has_state {
        return Ok(false);
    }
    let staged = database(&pending);
    if !present(&staged)? {
        return Err(StoreError::MissingEntry { name: named(&staged) });
    }
    let staged_state = pending.join(view::FILE);
    if present(&staged_state)? {
        return Err(StoreError::UnexpectedEntry { name: named(&staged_state) });
    }
    Ok(true)
}
