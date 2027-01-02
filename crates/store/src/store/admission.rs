//! Read-only store admission under the lock that opening and recovery keep.

use core::fmt;
use core::ops::Bound;
use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::io::ErrorKind;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use parity_scale_codec::DecodeAll as _;
use rayon::iter::{IntoParallelRefIterator as _, ParallelIterator as _};
use rayon::slice::ParallelSlice as _;
use redb::{
    ReadOnlyDatabase, ReadOnlyTable, ReadTransaction, ReadableDatabase as _, ReadableTable as _,
};
use rustix::fs::OFlags;
use shukuzo_core::merkle::Entry;
use sp_core::H256;

use crate::chain::Persisted;
use crate::file::{self, Kind, Range, Storage};
use crate::import::index::identity;
use crate::pruning::Pruning;
use crate::store::{self, Lock, view};
use crate::{StoreError, pin};

pub(crate) const CREATING: &str = "creating";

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
    Existing { lock: Lock, admitted: Box<Existing> },
}

pub(crate) struct Existing {
    /// The chain database, opened read-only, which a reader's store keeps as its own.
    pub db: ReadOnlyDatabase,
    /// The state database, opened read-only, which a reader's store keeps as its own.
    pub state: ReadOnlyDatabase,
    pub read: ReadTransaction,
    pub chain: Persisted,
    pub pruning: Pruning,
    pub files: Files,
}

const _: () = assert!(
    size_of::<Existing>()
        == (2 * size_of::<ReadOnlyDatabase>()
            + size_of::<ReadTransaction>()
            + size_of::<Persisted>()
            + size_of::<Pruning>()
            + size_of::<Files>())
        .next_multiple_of(align_of::<Existing>()),
    "an admitted store is its two databases, read, chain identity, pruning and files",
);

/// The file catalogue as the one pass of admission over the file tables read it.
#[derive(Default)]
pub(crate) struct Files {
    /// The rows of the kept files' table.
    pub kept: Vec<Filed>,
    /// The retired identities, by their catalogue key.
    pub replays: BTreeMap<(Kind, u32), [u8; size_of::<H256>()]>,
    /// The directory of each kept file, for its first reader.
    pub checked: pin::Checked,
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
    pub(crate) fn inspect(path: &Path, cache_bytes: u64, roots: Roots) -> Result<Self, StoreError> {
        let (directory, held) = match store::lock(path) {
            Ok(locked) => locked,
            Err(StoreError::MissingStore { path: _ }) => {
                return Ok(Self { directory: path.to_path_buf(), source: Source::Absent });
            }
            Err(error) => return Err(error),
        };
        let main = store::database(&directory);
        let source = if present(&main)? {
            Source::Existing {
                lock: held,
                admitted: Box::new(existing(&directory, &main, cache_bytes, roots)?),
            }
        } else {
            incomplete(&directory)?;
            Source::Fresh(held)
        };
        Ok(Self { directory, source })
    }

    /// Whether an admitted store has already published its databases.
    pub fn exists(&self) -> bool {
        matches!(self.source, Source::Existing { lock: _, admitted: _ })
    }

    /// Refuses `requested` where the admitted store records a pruning its open would not change
    /// to it; a store not yet made takes any.
    pub fn check_pruning(&self, requested: crate::pruning::Request) -> Result<(), StoreError> {
        match &self.source {
            Source::Existing { lock: _, admitted } => requested.admit(&admitted.pruning).map(drop),
            Source::Absent | Source::Fresh(_) => Ok(()),
        }
    }

    /// The chain inputs the admitted store keeps, which type its chain without asking the genesis
    /// code again; a store not yet made keeps none.
    pub fn chain(&self) -> Option<&Persisted> {
        match &self.source {
            Source::Existing { lock: _, admitted } => Some(&admitted.chain),
            Source::Absent | Source::Fresh(_) => None,
        }
    }

    /// Whether the open creates the store: its directory holds nothing an earlier run kept.
    pub(crate) const fn fresh(&self) -> bool {
        matches!(self.source, Source::Fresh(_))
    }

    /// Opens the admitted store, which already exists, for reading only: the open writes neither
    /// database nor any other file, and refuses a store only the node's open can serve.
    pub fn open_existing(
        self,
        chain: crate::chain::Request,
        resources: crate::Resources,
    ) -> Result<Arc<crate::Store>, StoreError> {
        crate::Store::accepted(
            self,
            chain,
            resources,
            crate::pruning::Request::default(),
            None,
            None,
        )?
        .open()
    }

    /// Accepts the inputs of a creating open of the admitted store and its resources, making and
    /// changing nothing.
    /// Building the store's write metrics can fail.
    pub fn accept<'open>(
        self,
        chain: crate::chain::Request,
        pruning: crate::pruning::Request,
        resources: crate::Resources,
        registry: Option<&'open substrate_prometheus_endpoint::Registry>,
        randomness: &'open crate::Randomness,
    ) -> Result<crate::Accepted<'open>, StoreError> {
        crate::Store::accepted(self, chain, resources, pruning, registry, Some(randomness))
    }

    pub(crate) fn create_directory(
        self,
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
            Source::Existing { lock: _, admitted: _ } => {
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
        let (directory, held) =
            store::lock(&self.directory).map_err(|error| creating(&self.directory, error))?;
        // reason: the caller chose its new store for an absent path; anything another process left
        // there since is not the store it chose.
        if fs::read_dir(&directory).map_err(crate::error::access(&directory))?.next().is_some() {
            return Err(StoreError::OccupiedPath { path: self.directory });
        }
        // reason: whoever made the directory, this creator or one that stopped, the name is
        // durable only when its parent is synchronized.
        synced_parent(&directory, writes);
        Ok(Self { directory, source: Source::Fresh(held) })
    }

    pub(crate) fn into_parts(self) -> (PathBuf, Source) {
        (self.directory, self.source)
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
        store::sync_directory(writes, parent);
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
    store::require_tables(&read)?;
    crate::finality::check_consensus_versions(&read)?;
    let chain = kept_chain(&read)?;
    let pruning = kept_pruning(&read)?;
    let state = read_only(&directory.join(view::FILE), cache_bytes, roots)?;
    let state_read = state.begin_read()?;
    store::open_state_tables(&state_read)?;
    state_identity(&read, &state_read)?;
    let applied = check_applied(&read, &state_read)?;
    drop(state_read);
    let (applied_block, drained) = applied.unwrap_or((0, 0));
    let files = kept_files(directory, &read, &chain, applied_block, drained)?;
    if let Some((block, _)) = applied {
        check_close_frontier(&read, block, chain.blocks_per_file())?;
    }
    crate::execution::admit_directory(directory, roots)?;
    Ok(Existing { db, state, read, chain, pruning, files })
}

/// The subdirectories a store owns, each a directory of its own wherever it exists, so that
/// enumerating or removing their entries stays inside the store. Any other file at one of these
/// names does not open as the directory it names.
const OWNED: [&str; 2] = ["pending", "executions"];

fn owned_directories(directory: &Path) -> Result<(), StoreError> {
    for name in OWNED {
        let path = directory.join(name);
        if entry_metadata(&path)?.is_some_and(|metadata| !metadata.is_dir()) {
            return Err(StoreError::MistypedEntry { name: store::named(&path) });
        }
    }
    Ok(())
}

fn kept_pruning(read: &ReadTransaction) -> Result<Pruning, StoreError> {
    let table = read.open_table(store::PRUNING)?;
    let Some(row) = table.get(0)? else { return Err(StoreError::MissingRecord) };
    Pruning::decode(row.value())
}

fn kept_chain(read: &ReadTransaction) -> Result<Persisted, StoreError> {
    let table = read.open_table(store::CHAIN)?;
    let Some(row) = table.get(0)? else { return Err(StoreError::MissingRecord) };
    Persisted::read(row.value())
}

fn state_identity(chain: &ReadTransaction, state: &ReadTransaction) -> Result<(), StoreError> {
    let chain_id = chain.open_table(store::STORE_ID)?.get(())?.map(|row| row.value());
    let state_id = state.open_table(store::STORE_ID)?.get(())?.map(|row| row.value());
    match (chain_id, state_id) {
        (Some(chain_id), Some(state_id)) if chain_id == state_id => Ok(()),
        (Some(_), Some(_)) => Err(StoreError::RecordMismatch),
        (None, _) | (_, None) => Err(StoreError::MissingRecord),
    }
}

/// Before the chain has any state, its companion can hold an unrecorded state import.
fn check_applied(
    chain: &ReadTransaction,
    state: &ReadTransaction,
) -> Result<Option<(u32, u32)>, StoreError> {
    let drained = chain.open_table(store::DRAINED)?.get(())?.map(|row| row.value().0);
    let head = store::resume(chain)?.committed;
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
        chain.open_table(store::KEY_LOOKUP)?.get(hash)?.is_some_and(|row| row.value() == number)
    };
    if !canonical {
        return Err(StoreError::RecordMismatch);
    }
    Ok(Some((number, drained)))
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

type Catalogue = ReadOnlyTable<(store::Stored<Kind>, u32), store::RawRecord>;

/// Reads the rows of `catalogue`, those of several kinds beside each other, so that the pass over
/// them waits for none of their pages. It ends at the first page that cannot be read, since the
/// database answers every later read with a failure that no longer names the cause.
fn read_ahead(catalogue: &Catalogue) -> Result<(), redb::StorageError> {
    let mut kinds = Vec::new();
    let mut after = kind_after(catalogue, &[])?;
    // Bound: each pass finds a kind of the catalogue above the one before it.
    while let Some(kind) = after {
        after = kind_after(catalogue, &kind)?;
        kinds.push(kind);
    }
    kinds.par_iter().map(|kind| read_kind(catalogue, kind)).collect()
}

/// Reads the rows of `kind` in `catalogue`.
fn read_kind(catalogue: &Catalogue, kind: &[u8]) -> Result<(), redb::StorageError> {
    let mut rows = catalogue.range((kind, 0)..=(kind, u32::MAX))?;
    // Bound: each pass moves to a later row of the kind.
    while rows.advance()? {}
    Ok(())
}

/// The encoding of the first kind after `kind` in `catalogue`.
fn kind_after(catalogue: &Catalogue, kind: &[u8]) -> Result<Option<Box<[u8]>>, redb::StorageError> {
    let mut rows = catalogue.range((Bound::Excluded((kind, u32::MAX)), Bound::Unbounded))?;
    let Some(row) = rows.next() else { return Ok(None) };
    let (key, _) = row?;
    let (next, _) = key.value();
    Ok(if next > kind { Some(Box::from(next)) } else { None })
}

/// Admits every record of the file tables, returning the catalogue they hold.
fn kept_files(
    directory: &Path,
    read: &ReadTransaction,
    chain: &Persisted,
    applied: u32,
    drained: u32,
) -> Result<Files, StoreError> {
    let mut files = Files::default();
    let (mut named, mut hashes) = (Vec::new(), BTreeSet::new());
    let mut journals = BTreeMap::new();
    let catalogue = read.open_table(store::RAW_FILES)?;
    read_ahead(&catalogue)?;
    for row in catalogue.iter()? {
        let (key, record) = row?;
        let (encoded, first) = key.value();
        let kind = catalogue_kind(encoded)?;
        let file::RecordOf { file, range, crc, writes } = store::catalogue_record(record.value())?;
        let writes = file::LogicalWrites::decode_all(&mut &*writes)?;
        if range.blocks().is_empty() {
            return Err(StoreError::InvalidExtent);
        }
        if hashes.insert(file.hash()) {
            named.push((file, crc));
        }
        if *range.blocks().start() != first {
            return Err(StoreError::MalformedFile { file });
        }
        let journal = kind == Kind::Chain(file::Chain::Merkle);
        let unapplied = applied < first && first <= drained;
        if journal
            && unapplied
            && let Range::Segment(blocks) = &range
        {
            let _ = journals.insert(first, *blocks.end());
        }
        files.kept.push(Filed {
            key: (kind, first),
            tag: encoded.first().copied(),
            record: file::Record { file, range, crc, writes },
        });
    }
    let bindings = admitted(directory, &named, chain, &mut files.checked)?;
    for Filed { key: (kind, _), tag: _, record } in &files.kept {
        let file = record.file;
        let AdmittedBinding { file: admitted, crc, binding } =
            bindings.get(&file.hash()).expect("each row's file was admitted");
        if (*admitted, *crc) != (file, record.crc) {
            return Err(StoreError::RecordMismatch);
        }
        let (physical, region) = (binding.domain(), file::domain(kind, &record.range));
        if binding.kind != file::packed::Kind::of(kind)
            || physical.first > region.first
            || region.last > physical.last
        {
            return Err(StoreError::MalformedFile { file });
        }
    }
    for row in read.open_table(store::RAW_REPLAY_FILES)?.iter()? {
        let (key, hash) = row?;
        let (encoded, first) = key.value();
        let kind = catalogue_kind(encoded)?;
        let _ = files.replays.insert((kind, first), hash.value());
    }
    drained_segments(journals, applied, drained)?;
    Ok(files)
}

/// The most files admission waits for at once.
const READERS: usize = 16;

struct AdmittedBinding {
    file: file::File,
    crc: u32,
    binding: file::packed::Binding,
}

/// The binding of each of the distinct `files`, by its hash, each file read once and its directory
/// kept in `checked`. The threads of the pool, [`READERS`] of them at most, read the files beside
/// each other.
fn admitted(
    directory: &Path,
    files: &[(file::File, u32)],
    chain: &Persisted,
    checked: &mut pin::Checked,
) -> Result<BTreeMap<H256, AdmittedBinding>, StoreError> {
    let read: Vec<_> = files
        .par_chunks(files.len().div_ceil(READERS).max(1))
        .flat_map_iter(|files| {
            files.iter().map(|(file, crc)| admit_binding(directory, file, *crc, chain))
        })
        .collect();
    let mut bindings = BTreeMap::new();
    for admitted in read {
        let (admitted, footer, bytes) = admitted?;
        let hash = admitted.file.hash();
        checked.record_directory(&hash, footer, bytes);
        let _ = bindings.insert(hash, admitted);
    }
    Ok(bindings)
}

/// The binding of `file`, checked by its length, `crc` and `chain`, with the directory it was read
/// from.
fn admit_binding(
    directory: &Path,
    file: &file::File,
    crc: u32,
    chain: &Persisted,
) -> Result<(AdmittedBinding, file::packed::Footer, Arc<[u8]>), StoreError> {
    let (input, metadata) = match store::regular(&directory.join(file.name()), OFlags::RDONLY) {
        Ok(Some(opened)) => opened,
        Ok(None) => return Err(StoreError::MalformedFile { file: *file }),
        Err(StoreError::AccessPath { path: _, source }) if source.kind() == ErrorKind::NotFound => {
            return Err(StoreError::MissingFile { file: *file });
        }
        Err(error) => return Err(error),
    };
    if metadata.len() != file.bytes() {
        return Err(StoreError::MalformedFile { file: *file });
    }
    let (footer, bytes, binding) = file::packed::Directory::admit(
        &input,
        file.bytes(),
        crc,
        chain.genesis(),
        chain.blocks_per_file(),
    )
    .map_err(|error| file::raw::local_error(file, None, error))?;
    Ok((AdmittedBinding { file: *file, crc, binding }, footer, bytes))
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

/// The kind a catalogue names, validating current Index identities.
fn catalogue_kind(encoded: &[u8]) -> Result<Kind, StoreError> {
    let kind = Kind::decode_all(&mut &*encoded)?;
    if let Kind::Storage(
        Storage::Changes(entry @ Entry::Index(_)) | Storage::Snapshot(entry @ Entry::Index(_)),
    ) = &kind
    {
        let _ = identity::decode(entry)?;
    }
    Ok(kind)
}

fn read_only(path: &Path, cache_bytes: u64, roots: Roots) -> Result<ReadOnlyDatabase, StoreError> {
    let Some(metadata) = entry_metadata(path)? else {
        return Err(StoreError::MissingEntry { name: store::named(path) });
    };
    if !metadata.is_file() {
        return Err(StoreError::MistypedEntry { name: store::named(path) });
    }
    if metadata.len() == 0 {
        return Err(StoreError::StoreEmpty);
    }
    let database =
        store::builder(cache_bytes).open_read_only_with_recovery(path, roots == Roots::Verified)?;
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
            let path = store::named(&entry_path);
            let declared = name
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

/// Checks that a directory without a main database holds only empty scratch or an interrupted
/// creation's files, which a creating open discards before creating again.
fn incomplete(directory: &Path) -> Result<(), StoreError> {
    owned_directories(directory)?;
    let pending = directory.join("pending");
    let published = directory.join(view::FILE);
    let has_pending = present(&pending)?;
    let state = entry_metadata(&published)?;
    let has_state = state.is_some();
    let intent = pending.join(CREATING);
    let creating = present(&intent)?;
    if state.is_some_and(|metadata| !metadata.is_file()) {
        return Err(StoreError::MistypedEntry { name: store::named(&published) });
    }
    // reason: a published state beside no main and no creation intent is a store that lost its
    // main database, whatever else the directory holds.
    if has_state && !creating {
        return Err(StoreError::MissingEntry { name: store::named(&store::database(directory)) });
    }
    if !creating {
        only(directory, &["pending"], &[])?;
        if has_pending {
            only(&pending, &[], &[])?;
        }
        return Ok(());
    }
    only(directory, &["pending"], &[view::FILE, store::block_times::FILE])?;
    only(&pending, &[CREATING], &["store.redb", view::FILE])?;
    only(&intent, &[], &[])
}
