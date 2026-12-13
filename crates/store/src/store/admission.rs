//! Read-only store admission under the lock that opening and recovery keep.

use core::fmt;
use std::collections::BTreeMap;
use std::fs;
use std::io::ErrorKind;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use parity_scale_codec::{Decode as _, DecodeAll as _};
use rustix::fs::OFlags;
use shukuzo_core::merkle::Entry;
use sp_core::H256;

use redb::{
    ReadOnlyDatabase, ReadTransaction, ReadableDatabase as _, ReadableTable as _, TableDefinition,
    TableHandle as _,
};

use crate::StoreError;
use crate::chain::Persisted;
use crate::file::{self, Kind, Range, Storage};
use crate::import::index::identity;
use crate::pruning::Pruning;
use crate::state::flat;
use crate::store::blockchain::HASH_LEN;
use crate::store::{
    CHAIN, DRAINED, FLAT_ROWS, KEY_LOOKUP, Lock, METADATA, PRUNING, RAW_FILES, RAW_PENDING,
    RAW_REPLAY_FILES, STORE_ID, Stored, builder, catalogue_record, database, lock, named,
    open_state_tables, regular, require_tables, resume, view,
};

pub(crate) const CREATING: &str = "creating-v3";

/// The published Index revision whose records every open skips and the node's open retires.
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
    /// The chain database, opened read-only, which a reader's store keeps as its own.
    pub db: ReadOnlyDatabase,
    /// The state database, opened read-only, which a reader's store keeps as its own.
    pub state: ReadOnlyDatabase,
    pub read: ReadTransaction,
    /// The chain database's version, one this binary opens.
    pub version: u32,
    pub chain: Persisted,
    pub pruning: Pruning,
    pub files: Files,
    /// The damaged execution checkpoints, which the execution discards when it starts.
    pub damaged: Vec<StoreError>,
}

const _: () = assert!(
    size_of::<Existing>()
        == (2 * size_of::<ReadOnlyDatabase>()
            + size_of::<ReadTransaction>()
            + size_of::<u32>()
            + size_of::<Persisted>()
            + size_of::<Pruning>()
            + size_of::<Files>()
            + size_of::<Vec<StoreError>>())
        .next_multiple_of(align_of::<Existing>()),
    "an admitted store is its two databases, read, version, chain identity, pruning, files and damaged checkpoints",
);

/// The file catalogue as the one pass of admission over the file tables read it.
#[derive(Default)]
pub(crate) struct Files {
    /// The rows of the kept files' table.
    pub kept: Vec<Filed>,
    /// The retired identities, by their catalogue key.
    pub replays: BTreeMap<(Kind, u32), [u8; HASH_LEN]>,
    /// Whether a table holds a record of the legacy Index revision.
    pub legacy: bool,
}

/// A row of the kept files' table: its key, the tag its stored kind begins with, and its record.
pub(crate) struct Filed {
    pub key: (Kind, u32),
    pub tag: Option<u8>,
    pub record: file::Record,
}

const _: () = assert!(
    size_of::<Filed>()
        == (size_of::<(Kind, u32)>() + size_of::<Option<u8>>() + size_of::<file::Record>())
            .next_multiple_of(align_of::<Filed>()),
    "a kept file's row is its key, tag and record",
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

    /// The chain inputs the admitted store keeps, which type its chain without asking the genesis
    /// code again; a store not yet made keeps none.
    pub fn chain(&self) -> Option<&Persisted> {
        match &self.source {
            Source::Existing { lock: _, admitted } | Source::Unnamed { lock: _, admitted } => {
                Some(&admitted.chain)
            }
            Source::Absent | Source::Fresh(_) => None,
        }
    }

    /// Opens the admitted store, which already exists, for reading only: the open writes neither
    /// database nor any other file, and refuses a store only the node's open can serve.
    ///
    /// # Errors
    ///
    /// [`StoreError::MissingStore`] where nothing is admitted, and the refusals of the open.
    pub fn open_existing(
        self,
        chain: crate::chain::Request,
        resources: crate::Resources,
    ) -> Result<Arc<crate::Store>, StoreError> {
        let share = crate::store::MERGE_DESCRIPTORS;
        crate::Store::accepted(self, chain, resources, None, share)?.open()
    }

    /// Accepts the inputs of a creating open of the admitted store and its resources, making and
    /// changing nothing.
    ///
    /// # Errors
    ///
    /// The failure to build the store's write metrics.
    pub fn accept<'open>(
        self,
        chain: crate::chain::Request,
        pruning: crate::pruning::Request,
        resources: crate::Resources,
        registry: Option<&'open substrate_prometheus_endpoint::Registry>,
        randomness: &'open crate::Randomness,
    ) -> Result<crate::Accepted<'open>, StoreError> {
        let creating = crate::store::Creating { pruning, registry, randomness };
        let share = crate::store::MERGE_DESCRIPTORS;
        crate::Store::accepted(self, chain, resources, Some(&creating), share)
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
            Err(error) => return Err(crate::error::access(&self.directory)(error)),
        }
        let locked = crate::Store::admit_directory(&self.directory, cache_bytes)
            .map_err(|error| creating(&self.directory, error))?;
        // reason: the caller chose its new store for an absent path; a store or an unfinished
        // creation another process left there since is not the one it chose.
        if !matches!(locked.source, Source::Fresh(_))
            || fs::read_dir(&locked.directory)
                .map_err(crate::error::access(&locked.directory))?
                .next()
                .is_some()
        {
            return Err(StoreError::OccupiedPath { path: self.directory });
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
            Err(StoreError::MissingStore { path: _ }) => {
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
        StoreError::AccessPath { path: _, source }
            if source.raw_os_error() == Some(rustix::io::Errno::NOTDIR.raw_os_error())
    );
    if not_directory && fs::metadata(path).is_ok_and(|metadata| !metadata.is_dir()) {
        StoreError::OccupiedPath { path: PathBuf::from(path) }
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
        Err(error) => Err(crate::error::access(path)(error)),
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
    let db = read_only(main, cache_bytes, roots)?;
    let read = db.begin_read()?;
    let version = require_tables(&read)?;
    crate::finality::check_consensus_versions(&read)?;
    let chain = kept_chain(&read, version)?;
    let pruning = kept_pruning(&read)?;
    let state = read_only(&directory.join(view::FILE), cache_bytes, roots)?;
    let state_read = state.begin_read()?;
    open_state_tables(&state_read)?;
    state_identity(&read, &state_read)?;
    flat_revision(&read)?;
    let applied = check_applied(&read, &state_read)?;
    drop(state_read);
    let files = kept_files(directory, &read, &chain, applied.unwrap_or(0))?;
    if let Some(block) = applied {
        check_close_frontier(&read, block, chain.blocks_per_file())?;
    }
    let damaged = crate::execution::admit_directory(directory, roots)?;
    Ok(Existing { db, state, read, version, chain, pruning, files, damaged })
}

/// The subdirectories a store owns, each a directory of its own wherever it exists, so that
/// enumerating or removing their entries stays inside the store. Any other file at one of these
/// names does not open as the directory it names.
const OWNED: [&str; 2] = ["pending", "executions"];

fn owned_directories(directory: &Path) -> Result<(), StoreError> {
    for name in OWNED {
        let path = directory.join(name);
        match fs::symlink_metadata(&path) {
            Ok(metadata) if metadata.is_dir() => {}
            Ok(_) => return Err(StoreError::MistypedEntry { name: named(&path) }),
            Err(error) if error.kind() == ErrorKind::NotFound => {}
            Err(error) => return Err(crate::error::access(&path)(error)),
        }
    }
    Ok(())
}

fn kept_pruning(read: &ReadTransaction) -> Result<Pruning, StoreError> {
    let table = read.open_table(PRUNING)?;
    let Some(row) = table.get(0)? else { return Err(StoreError::MissingRecord) };
    Pruning::decode(row.value())
}

fn kept_chain(read: &ReadTransaction, version: u32) -> Result<Persisted, StoreError> {
    let table = read.open_table(CHAIN)?;
    let Some(row) = table.get(0)? else { return Err(StoreError::MissingRecord) };
    Persisted::read(row.value(), version)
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

/// Admits the revision of the fields kept files derive for the flat rows. The rows themselves are
/// checked where they are read: the head rows as the load builds the head's tries, and the graves
/// by check-store.
fn flat_revision(chain: &ReadTransaction) -> Result<(), StoreError> {
    let revision = chain.open_table(METADATA)?.get(FLAT_ROWS)?.map(|row| row.value());
    if revision != Some(flat::VERSION) {
        return Err(StoreError::UnsupportedFlatRevision { found: revision });
    }
    Ok(())
}

/// Before the chain has any state, its companion can hold an unrecorded state import.
fn check_applied(
    chain: &ReadTransaction,
    state: &ReadTransaction,
) -> Result<Option<u32>, StoreError> {
    let drained = chain.open_table(DRAINED)?.get(())?.map(|row| row.value().0);
    let head = resume(chain)?.committed;
    let frontier = state.open_table(view::APPLIED)?.get(())?.map(|row| row.value());
    let (Some(drained), Some(head), Some((number, hash))) = (drained, head, frontier) else {
        if drained.is_none() && head.is_none() {
            return Ok(None);
        }
        return Err(StoreError::RecordMismatch);
    };
    if number > drained || drained > head.number() {
        return Err(StoreError::RecordMismatch);
    }
    let canonical = if number == head.number() {
        head.hash().0 == hash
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

/// Admits every record of the file tables, returning the catalogue they hold.
fn kept_files(
    directory: &Path,
    read: &ReadTransaction,
    chain: &Persisted,
    applied: u32,
) -> Result<Files, StoreError> {
    let mut files = Files::default();
    let mut packed = BTreeMap::new();
    let mut journals = BTreeMap::new();
    let drained = match read.open_table(DRAINED)?.get(())? {
        Some(row) => row.value().0,
        None => 0,
    };
    for table in [RAW_FILES, RAW_PENDING] {
        let kept = table.name() == RAW_FILES.name();
        for row in read.open_table(table)?.iter()? {
            let (key, record) = row?;
            let (encoded, first) = key.value();
            let (kind, revision) = catalogue_kind(encoded)?;
            // reason: no read names an earlier revision's records, which the node's open retires.
            if revision == Some(LEGACY_INDEX_VERSION) {
                files.legacy = true;
                continue;
            }
            let file::RecordOf { file, range, crc, writes } = catalogue_record(record.value())?;
            let writes = file::LogicalWrites::decode_all(&mut &*writes)?;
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
            let journal = kept && kind == Kind::Chain(file::Chain::Merkle);
            let unapplied = applied < first && first <= drained;
            if journal
                && unapplied
                && let Range::Segment(blocks) = &range
            {
                let _ = journals.insert(first, *blocks.end());
            }
            if kept {
                files.kept.push(Filed {
                    key: (kind, first),
                    tag: encoded.first().copied(),
                    record: file::Record { file, range, crc, writes },
                });
            }
        }
    }
    for row in read.open_table(RAW_REPLAY_FILES)?.iter()? {
        let (key, hash) = row?;
        let (encoded, first) = key.value();
        let (kind, revision) = catalogue_kind(encoded)?;
        if revision == Some(LEGACY_INDEX_VERSION) {
            files.legacy = true;
            continue;
        }
        let _ = files.replays.insert((kind, first), hash.value());
    }
    drained_segments(journals, applied, drained)?;
    Ok(files)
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
        Err(StoreError::AccessPath { path: _, source }) if source.kind() == ErrorKind::NotFound => {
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

/// Refuses unless the recorded segments drained after the applied block each begin where the
/// one before them ended and together reach the drained block: open builds the drained state's
/// tries from the segments' keys.
fn drained_segments(
    segments: BTreeMap<u32, u32>,
    applied: u32,
    drained: u32,
) -> Result<(), StoreError> {
    let mut before = applied;
    for (first, end) in segments {
        if before.checked_add(1) != Some(first) || end < first || end > drained {
            return Err(StoreError::RecordMismatch);
        }
        before = end;
    }
    if before < drained {
        return Err(StoreError::RecordMismatch);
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

/// Retires the derived Index records of the legacy revision, which admission found.
pub(crate) fn retire_derived_records(
    db: &redb::Database,
    writes: &crate::metrics::Writes,
) -> Result<(), StoreError> {
    let write = db.begin_write()?;
    let files = retire_from(&write, RAW_FILES)?;
    let pending = retire_from(&write, RAW_PENDING)?;
    let replay = retire_from(&write, RAW_REPLAY_FILES)?;
    if files || pending || replay {
        crate::store::files_changed(
            &mut write.open_table(METADATA)?,
            &mut write.open_table(crate::store::CATALOGUE_REVISION)?,
        )?;
        crate::sync::commit(write, writes)?;
    }
    Ok(())
}

fn retire_from<V: redb::Value + 'static>(
    write: &redb::WriteTransaction,
    table: TableDefinition<'_, (Stored<Kind>, u32), V>,
) -> Result<bool, StoreError> {
    let mut table = write.open_table(table)?;
    let mut refusal = None;
    let mut changed = false;
    for row in table.extract_if(|(encoded, _), _| match catalogue_kind(encoded) {
        Ok((_, revision)) => revision == Some(LEGACY_INDEX_VERSION),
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

fn read_only(path: &Path, cache_bytes: u64, roots: Roots) -> Result<ReadOnlyDatabase, StoreError> {
    let metadata = match fs::symlink_metadata(path) {
        Ok(metadata) => metadata,
        Err(error) if error.kind() == ErrorKind::NotFound => {
            return Err(StoreError::MissingEntry { name: named(path) });
        }
        Err(error) => return Err(crate::error::access(path)(error)),
    };
    if !metadata.is_file() {
        return Err(StoreError::MistypedEntry { name: named(path) });
    }
    if metadata.len() == 0 {
        return Err(StoreError::StoreEmpty);
    }
    let (database, _) =
        builder(cache_bytes).open_read_only_with_recovery(path, roots == Roots::Verified)?;
    Ok(database)
}

fn only(directory: &Path, directories: &[&str], files: &[&str]) -> Result<(), StoreError> {
    for entry in fs::read_dir(directory).map_err(crate::error::access(directory))? {
        let entry = entry.map_err(crate::error::access(directory))?;
        let name = entry.file_name();
        let entry_path = entry.path();
        let metadata = entry.metadata().map_err(crate::error::access(&entry_path))?;
        let allowed = if metadata.is_dir() {
            directories
        } else if metadata.is_file() {
            files
        } else {
            &[]
        };
        if !name.to_str().is_some_and(|name| allowed.contains(&name)) {
            let path = named(&entry_path);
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
    if !creating {
        only(directory, &["pending"], &[])?;
        if has_pending {
            only(&pending, &[], &[])?;
        }
        return Ok(false);
    }
    only(directory, &["pending"], &[view::FILE, crate::store::block_times::FILE])?;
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
