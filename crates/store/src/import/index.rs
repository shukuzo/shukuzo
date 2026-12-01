pub(crate) mod boundary;
pub(crate) mod closing;
pub(crate) mod domain;
mod encoding;
pub use encoding::LookupEncoding;
pub(crate) mod extract;
pub(crate) mod fold;
pub(crate) mod identity;
pub(crate) mod membership;
pub(crate) mod prepare;
pub(crate) mod snapshot;
pub(crate) mod stream;
pub(crate) use crate::import::index::snapshot::{
    Cursor, IndexedRow, Input, Rows, RunBuilder, Runs, Scratch, Snapshot,
};

use core::ops::{ControlFlow, RangeInclusive};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use frame_decode::storage::decode_storage_key_with_info;
use parity_scale_codec::{Compact, Decode as _, Encode as _};
use shukuzo_core::decode::program::Program;
use shukuzo_core::extrinsic::table::Table;
use shukuzo_core::memory::Charge;
use shukuzo_core::merkle::{Entry, Key};

use crate::chain::extension::Extension;
use crate::file::Kind;
use crate::import::Row;
use crate::schema::Storage;
use crate::store::Lease;
use crate::{
    BlockTrie, FlatStorage, Store, StoreError, availability, close, file, import, pruning, runtime,
};

/// Bytes of a SCALE `Compact<u32>` at its widest.
const COMPACT_LEN: usize = 5;

/// Bytes of a keyed event's key suffix: its pallet index, its variant index and its position.
const EVENT_SUFFIX_LEN: usize = 2 + COMPACT_LEN;

/// Pallet indices a byte names.
const PALLET_COUNT: usize = 256;

/// Bytes of a runtime metadata's hash.
const METADATA_HASH_LEN: usize = 32;

pub(crate) type Sources = BTreeMap<Entry, (Arc<Storage>, Vec<usize>)>;

/// One written index file awaiting publication.
struct Prepared {
    file: close::Replacement,
    /// The file's identity, held so its publication shares it.
    _identity: Arc<crate::pin::Identity>,
}

/// The canonical name this query installed and its cache entries until commit.
#[clippy::has_significant_drop]
struct StagedPath<'store> {
    path: Option<tempfile::TempPath>,
    hash: sp_core::H256,
    core: &'store crate::store::Core,
}

impl StagedPath<'_> {
    fn keep(&mut self) {
        if let Some(mut path) = self.path.take() {
            path.disable_cleanup(true);
        }
    }
}

impl Drop for StagedPath<'_> {
    fn drop(&mut self) {
        if let Some(path) = self.path.take() {
            // Match pin::remove: unlink before evicting the descriptor for the name.
            if let Err(error) = path.close() {
                log::warn!("could not remove staged index file {}: {error}", self.hash);
            }
            self.core.readers.remove(&self.hash);
            self.core.checked.lock().remove(&self.hash);
        }
    }
}

fn record<'store>(
    store: &'store Arc<Store>,
    state: &BlockTrie<FlatStorage>,
    kind: file::Storage,
    blocks: RangeInclusive<u32>,
    rows: &Rows<'_>,
    unpublished: &mut Option<StagedPath<'store>>,
) -> Result<Prepared, StoreError> {
    let from = *blocks.start();
    let range = match &kind {
        file::Storage::Snapshot(_) => file::Range::Snapshot(from),
        file::Storage::Changes(_) => file::Range::Changes(blocks.clone()),
    };
    let kind = Kind::Storage(kind);
    let removed = close::removed(store.core(), &kind, range.blocks())?;
    let mut cleanup_path = None;
    let (claim, counts) = close::persist_at(
        &store.core().directory,
        &store.core().writes,
        close::Flush::Flushed,
        |output| {
            let written = close::write(
                store,
                state,
                close::Region { kind: &kind, rows: Some(rows) },
                range.clone(),
                output,
                None,
            )?;
            if let Some((claim, _)) = &written {
                let target = store.core().directory.join(claim.file.name());
                if !target.try_exists().map_err(StoreError::Inspect)? {
                    let mut path =
                        tempfile::TempPath::try_from_path(target).map_err(StoreError::Inspect)?;
                    path.disable_cleanup(true);
                    cleanup_path = Some(path);
                }
            }
            Ok(written)
        },
        |_, data| Ok(data),
    )?
    // reason: close::write keeps Index files even when they contain no rows.
    .expect("an index file is always written");
    if let Some(mut path) = cleanup_path {
        path.disable_cleanup(false);
        *unpublished =
            Some(StagedPath { path: Some(path), hash: claim.file.hash(), core: store.core() });
    }
    // The flushed file was hashed by the writer. Capture can read its directory now.
    store.core().checked.lock().insert(&claim.file.hash(), None);
    let identity = {
        let _files_guard = store.core().files.read();
        crate::pin::identity(store.core(), &(kind.clone(), from), &claim.file)?
    };
    let file = close::Replacement::new(kind, range, &claim, &counts, removed)?;
    Ok(Prepared { file, _identity: identity })
}

fn publish(
    store: &Arc<Store>,
    state: BlockTrie<FlatStorage>,
    mut records: Vec<Prepared>,
    unpublished: &mut [Option<StagedPath<'_>>],
) -> Result<bool, StoreError> {
    crate::sync::directory(store.core().writes.sync, &store.core().directory);
    store.core().writes.directory_syncs.inc();
    let _files_guard = store.core().files.write();
    let writing = store.core().writing.lock();
    let transaction = store.core().db.begin_write()?;
    let mut files = transaction.open_table(crate::store::FILES)?;
    for prepared in &records {
        if !prepared.file.removed.matches(&files)? {
            drop(files);
            drop(transaction);
            drop(writing);
            // Query staging owns cleanup of only its new names. Retirement here could
            // queue deletion of a preexisting name or a later retry of the same hash.
            return Ok(false);
        }
    }
    let mut catalogue_revision = transaction.open_table(crate::store::CATALOGUE_REVISION)?;
    crate::store::files_changed(
        &mut transaction.open_table(crate::store::METADATA)?,
        &mut catalogue_revision,
    )?;
    let mut next = store.core().facts();
    for prepared in &mut records {
        prepared.file.install(store.core(), &mut files, &mut next)?;
    }
    drop(files);
    drop(state);
    drop(catalogue_revision);
    // A commit error can follow a durable write. Reopen must decide which names are kept.
    for path in unpublished.iter_mut().flatten() {
        path.keep();
    }
    store.commit_flushed(transaction, next)?;
    for prepared in records {
        prepared.file.removed.retire_except(Some(&prepared.file.record.file));
    }
    drop(writing);
    Ok(true)
}

/// The first history point, which every store holding history has.
pub(crate) fn first_point(metadata: &redb::ReadOnlyTable<u8, u32>) -> Result<u32, StoreError> {
    let Some(point) = crate::store::metadata_row(metadata, crate::store::FIRST)? else {
        return Err(StoreError::MissingHead);
    };
    Ok(point)
}

/// The state an index file's storage rows derive after, `parent` being its first block's parent
/// state, or the snapshot block. The index's membership at the first history point `history` is
/// its snapshot there, so a changes file starting at that point derives storage presence changes
/// only after it, and its bodies from its first block.
pub(crate) fn derived_after(kind: &file::Storage, parent: u32, history: u32) -> u32 {
    match kind {
        file::Storage::Snapshot(_) => parent,
        file::Storage::Changes(_) => parent.max(history),
    }
}

type Declarations = Vec<(RangeInclusive<u32>, Option<Sources>)>;

/// The writer a closing's index snapshot builds its runs with, and the lease holding the closing's
/// files while the snapshot reads them.
#[derive(Clone, Copy)]
pub(crate) struct Writer<'held> {
    /// Gives the scratch directory the runs spill to.
    pub writing: &'held close::Writing<'held>,
    /// Holds the closing's files.
    pub lease: &'held Arc<Lease>,
}

pub(crate) enum SnapshotMode<'held> {
    Full(&'held Declarations),
    Merged {
        previous: close::snapshot::Previous<'held>,
        files: &'held crate::store::Catalogue,
        excluded: Arc<(BTreeSet<Entry>, Charge)>,
    },
}

impl<'held> SnapshotMode<'held> {
    pub(crate) fn new(
        declarations: Option<&'held Declarations>,
        previous: Option<close::snapshot::Previous<'held>>,
        files: &'held crate::store::Catalogue,
        end: u32,
    ) -> Result<Option<Self>, StoreError> {
        let Some(declarations) = declarations else { return Ok(None) };
        if let Some(previous) = previous
            && previous.block < end
            && declarations_stable(declarations, previous.block, end)
        {
            return Ok(Some(Self::Merged {
                previous,
                files,
                excluded: occurrence_exclusions(declarations, end, None)?,
            }));
        }
        Ok(declarations
            .last()
            .filter(|(_, sources)| sources.is_some())
            .map(|_| Self::Full(declarations)))
    }

    pub(crate) fn snapshot<B: sp_state_machine::Backend<sp_runtime::traits::BlakeTwo256>>(
        &self,
        writer: Writer<'_>,
        state: &B,
        entry: &Entry,
        end: u32,
        current: &BTreeMap<(Kind, u32), close::snapshot::Current>,
    ) -> Result<Snapshot, StoreError> {
        let Writer { writing, lease } = writer;
        match self {
            Self::Full(declarations) => {
                let builder = RunBuilder::new_in(writing.scratch()?, end, None, Arc::clone(lease))?;
                snapshot_from_state(
                    builder,
                    state,
                    entry,
                    declarations,
                    end,
                    writing.extension(),
                    None,
                )
            }
            Self::Merged { previous, files, excluded } => Ok(close::snapshot::merged(
                &close::snapshot::Merging { writing, files, lease },
                entry,
                *previous,
                end,
                current,
                Arc::clone(excluded),
                None,
            )?),
        }
    }
}

fn same_declarations(left: Option<&Sources>, right: Option<&Sources>) -> bool {
    match (left, right) {
        (None, None) => true,
        (Some(left), Some(right)) => {
            // reason: the length comparison directly above makes both sides the same length.
            left.len() == right.len()
                && left.iter().zip(right).all(|(left, right)| {
                    left.0 == right.0
                        && left.1.0.metadata() == right.1.0.metadata()
                        && left.1.1 == right.1.1
                })
        }
        (None, Some(_)) | (Some(_), None) => false,
    }
}

pub(crate) fn declarations_stable(
    declarations: &[(RangeInclusive<u32>, Option<Sources>)],
    since: u32,
    end: u32,
) -> bool {
    let mut declarations =
        declarations.iter().filter(|(range, _)| *range.start() <= end && *range.end() >= since);
    let Some((_, first)) = declarations.next() else { return false };
    declarations.all(|(_, next)| same_declarations(first.as_ref(), next.as_ref()))
}

pub(crate) fn occurrence_exclusions(
    declarations: &[(RangeInclusive<u32>, Option<Sources>)],
    end: u32,
    budget: Option<&Arc<shukuzo_core::memory::Budget>>,
) -> Result<Arc<(BTreeSet<Entry>, Charge)>, StoreError> {
    let mut charge =
        import::charge(budget, size_of::<(BTreeSet<Entry>, Charge)>() + 2 * size_of::<usize>())?;
    let declared = declarations
        .iter()
        .rev()
        .find(|(range, _)| range.contains(&end))
        .and_then(|(_, sources)| sources.as_ref());
    let entries = declared
        .into_iter()
        .flatten()
        .filter(|(entry, (_, positions))| **entry == Entry::Extrinsics || positions.is_empty())
        .map(|(entry, _)| entry);
    let excluded = availability::entries(entries, &mut charge)?;
    Ok(Arc::new((excluded, charge)))
}

/// The rows of the index snapshot of `index` at `point`, the state `state` holds, from the flat
/// rows of its declared sources. `state` supplies closing's captured flat rows; without it the
/// existing logical snapshot cursor reconstructs each source at `point` from held history.
pub(crate) fn snapshot(
    store: &Store,
    state: Option<&BlockTrie<FlatStorage>>,
    index: &Entry,
    schemas: &[(RangeInclusive<u32>, Option<Sources>)],
    point: u32,
    budget: Option<&Arc<shukuzo_core::memory::Budget>>,
    active: Option<&dyn Fn() -> bool>,
) -> Result<Snapshot, StoreError> {
    snapshot_from(store, state, index, schemas, point, budget, active)
}

pub(crate) fn snapshot_from<B: sp_state_machine::Backend<sp_runtime::traits::BlakeTwo256>>(
    store: &Store,
    state: Option<&B>,
    index: &Entry,
    schemas: &[(RangeInclusive<u32>, Option<Sources>)],
    point: u32,
    budget: Option<&Arc<shukuzo_core::memory::Budget>>,
    active: Option<&dyn Fn() -> bool>,
) -> Result<Snapshot, StoreError> {
    import::require_active(active)?;
    let (Selection { runs, required }, mut metadata) =
        snapshot_declarations(index, schemas, point, budget)?;
    // reason: the publication is loaded under the lease, and the reads it admits resolve their
    // files through it, which the lease keeps until it drops.
    let (lease, published) = {
        let _files_guard = store.core().files.read();
        let lease = store.core().lease(point);
        let published = store.core().published.load_full();
        if state.is_none() {
            let catalogue = published.file_catalogue(crate::store::FileAccess::Physical)?;
            for entry in &required {
                availability::held(store, &published.published, &(point..=point), entry)?;
                availability::prerequisite(store, &published, &catalogue, &(point..=point), entry)?;
            }
        }
        (lease, published)
    };
    let builder = RunBuilder::new(store, point, budget, Arc::new(lease))?;
    let declared = runs.first().expect("a selection holds at least one declaration").sources;
    let domain = snapshot_domain(index, declared, store.chain().extension(), &mut metadata)?;
    snapshot_keys(builder, declared, &domain, budget, active, |entry, prefix, append| match state {
        Some(state) => snapshot_state_keys(state, prefix, append),
        None => {
            let mut input = stream::Input::new(
                store.core(),
                &store.chain().genesis_hash(),
                file::Storage::Snapshot(entry.clone()),
                point..=point,
                budget,
                Arc::clone(&published),
            )?;
            while let Some(row) = input.take(active)? {
                let Some(_) = row.key().strip_prefix(prefix) else {
                    return Err(StoreError::UnexpectedKey);
                };
                if file::storage(row.payload())?.is_some() {
                    append(row.key())?;
                }
            }
            Ok(())
        }
    })
}

fn snapshot_declarations<'schemas>(
    index: &Entry,
    schemas: &'schemas [(RangeInclusive<u32>, Option<Sources>)],
    point: u32,
    budget: Option<&Arc<shukuzo_core::memory::Budget>>,
) -> Result<(Selection<'schemas>, Charge), StoreError> {
    let mut metadata = import::charge(budget, 0)?;
    let selection = declarations(
        &file::Storage::Snapshot(index.clone()),
        &(point..=point),
        schemas,
        &mut metadata,
    )?;
    Ok((selection, metadata))
}

fn snapshot_from_state<B: sp_state_machine::Backend<sp_runtime::traits::BlakeTwo256>>(
    builder: RunBuilder,
    state: &B,
    index: &Entry,
    declarations: &[(RangeInclusive<u32>, Option<Sources>)],
    point: u32,
    extension: &Extension,
    budget: Option<&Arc<shukuzo_core::memory::Budget>>,
) -> Result<Snapshot, StoreError> {
    let (Selection { runs, required: _ }, mut metadata) =
        snapshot_declarations(index, declarations, point, budget)?;
    let declared = runs.first().expect("a selection holds at least one declaration").sources;
    let domain = snapshot_domain(index, declared, extension, &mut metadata)?;
    snapshot_keys(builder, declared, &domain, budget, None, |_, prefix, append| {
        snapshot_state_keys(state, prefix, append)
    })
}

fn snapshot_domain(
    index: &Entry,
    sources: Option<&Sources>,
    extension: &Extension,
    admit: &mut Charge,
) -> Result<domain::TypeDomain, StoreError> {
    let Entry::Index(path) = index else { return Err(StoreError::UnsupportedEntry) };
    let (source, _) = sources
        .into_iter()
        .flatten()
        .map(|(_, declared)| declared)
        .find(|(_, positions)| !positions.is_empty())
        .ok_or(StoreError::UnsupportedMetadata)?;
    domain::TypeDomain::new(source.types(), extension, path, admit)
        .map_err(extract::alignment_error)
}

fn snapshot_state_keys<B: sp_state_machine::Backend<sp_runtime::traits::BlakeTwo256>>(
    state: &B,
    prefix: &[u8],
    append: &mut dyn FnMut(&[u8]) -> Result<(), StoreError>,
) -> Result<(), StoreError> {
    let mut args = sp_state_machine::IterArgs::default();
    args.prefix = Some(prefix);
    let Ok(keys) = state.keys(args) else { return Err(StoreError::ReadState) };
    for key in keys {
        let Ok(key) = key else { return Err(StoreError::ReadState) };
        let Some(_) = key.strip_prefix(prefix) else { return Err(StoreError::UnexpectedKey) };
        append(&key)?;
    }
    Ok(())
}

/// Adds one encoded member row to `rows`, first handing the rows to `snapshot` when the batch
/// would exceed its bytes.
fn push_row(
    snapshot: &mut RunBuilder,
    rows: &mut Vec<Vec<u8>>,
    charge: &mut Charge,
    term: &(&[u8], &Entry, &[u8]),
) -> Result<(), StoreError> {
    let bytes = term.encoded_size();
    let slots = if rows.len() == rows.capacity() {
        rows.capacity().max(4) * size_of::<Vec<u8>>()
    } else {
        0
    };
    if !rows.is_empty() && bytes + slots > import::BATCH_BYTES.saturating_sub(charge.bytes()) {
        snapshot.insert(rows)?;
        drop(core::mem::take(rows));
        charge.shrink(charge.bytes());
    }
    if rows.len() == rows.capacity() {
        let capacity = (2 * rows.capacity()).max(4);
        charge.grow((capacity - rows.capacity()) * size_of::<Vec<u8>>())?;
        rows.reserve_exact(capacity - rows.len());
    }
    charge.grow(bytes)?;
    let mut encoded = Vec::with_capacity(bytes);
    term.encode_to(&mut encoded);
    rows.push(encoded);
    Ok(())
}

fn snapshot_keys(
    mut snapshot: RunBuilder,
    sources: Option<&Sources>,
    domain: &domain::TypeDomain,
    budget: Option<&Arc<shukuzo_core::memory::Budget>>,
    active: Option<&dyn Fn() -> bool>,
    mut scan: impl FnMut(
        &Entry,
        &[u8],
        &mut dyn FnMut(&[u8]) -> Result<(), StoreError>,
    ) -> Result<(), StoreError>,
) -> Result<Snapshot, StoreError> {
    let mut rows = Vec::<Vec<u8>>::new();
    let mut charge = import::charge(budget, 0)?;
    let point = snapshot.point();
    for (entry, (schema, positions)) in sources.into_iter().flatten() {
        if positions.is_empty() {
            continue;
        }
        import::require_active(active)?;
        // reason: pruning's candidates contain only FRAME storage prefixes and Extrinsics, which schema omits.
        let Entry::Main(Key::Prefix(prefix)) = entry else { unreachable!("index storage source") };
        scan(entry, prefix.as_slice(), &mut |key: &[u8]| -> Result<(), StoreError> {
            let suffix = key.get(prefix.len()..).expect("a scanned key starts with its prefix");
            import::require_active(active)?;
            let mut scratch = import::charge(budget, 0)?;
            let projected = extract::storage_members(
                schema,
                positions,
                entry,
                key,
                point,
                domain,
                &mut scratch,
            )?;
            let mut members = BTreeSet::new();
            scratch.grow(availability::tree_bytes::<std::borrow::Cow<'_, [u8]>>(
                projected.len() * 2,
            )?)?;
            for member in projected {
                let bytes = domain
                    .encoded(member.declaration, member.bytes, &mut scratch)
                    .map_err(extract::alignment_error)?;
                let _ = members.insert(bytes);
            }
            for member in members {
                let term = (member.as_ref(), entry, suffix);
                push_row(&mut snapshot, &mut rows, &mut charge, &term)?;
            }
            Ok(())
        })?;
    }
    import::require_active(active)?;
    snapshot.insert(&rows)?;
    snapshot.finish().map(Snapshot::from)
}

/// One index changes file a closing derives.
pub(crate) struct Wanted<'index> {
    /// The index the file belongs to.
    index: &'index Entry,
    /// The kind of occurrence this physical region certifies.
    occurrence: Option<identity::Occurrence>,
    /// The index's declarations over the closing's blocks.
    declarations: &'index [(RangeInclusive<u32>, Option<Sources>)],
    /// The blocks the file covers.
    blocks: RangeInclusive<u32>,
}

impl<'index> Wanted<'index> {
    pub(crate) const fn new(
        index: &'index Entry,
        declarations: &'index [(RangeInclusive<u32>, Option<Sources>)],
        blocks: RangeInclusive<u32>,
    ) -> Self {
        Self { index, occurrence: None, declarations, blocks }
    }

    pub(crate) const fn kind(mut self, occurrence: identity::Occurrence) -> Self {
        self.occurrence = Some(occurrence);
        self
    }

    pub(crate) const fn occurrence(&self) -> Option<identity::Occurrence> {
        self.occurrence
    }

    fn derives(&self, requested: identity::Occurrence) -> bool {
        self.occurrence.is_none_or(|occurrence| occurrence == requested)
    }

    pub(crate) fn within(&self, blocks: RangeInclusive<u32>) -> Self {
        Self {
            index: self.index,
            occurrence: self.occurrence,
            declarations: self.declarations,
            blocks,
        }
    }

    pub(crate) const fn index(&self) -> &'index Entry {
        self.index
    }

    pub(crate) const fn blocks(&self) -> &RangeInclusive<u32> {
        &self.blocks
    }
}

pub(crate) fn schemas(
    runtimes: &runtime::Cache,
    metadata: &runtime::Metadata,
    extension: &Extension,
    selected: Option<&BTreeSet<Entry>>,
    charge: &mut Charge,
) -> Result<BTreeMap<Entry, Sources>, StoreError> {
    let mut indices = BTreeMap::new();
    let candidates = pruning::candidates(runtimes, metadata, extension, selected, charge)?;
    for (index, sources) in candidates {
        let mut schemas = Sources::new();
        for (entry, positions) in sources {
            if matches!(entry, Entry::Extrinsics) {
                continue;
            }
            let Some(schema) =
                runtimes.storage(&metadata.identity(), &entry, || Ok(Some(metadata.clone())))?
            else {
                return Err(StoreError::UnsupportedMetadata);
            };
            charge.grow(availability::tree_bytes::<(Entry, (Arc<Storage>, Vec<usize>))>(1)?)?;
            let _ = schemas.insert(entry, (schema, positions));
        }

        charge.grow(availability::tree_bytes::<(Entry, Sources)>(1)?)?;
        let _ = indices.insert(index, schemas);
    }
    Ok(indices)
}

/// The declaration runs over one file's blocks and the entries they declare.
struct Selection<'schemas> {
    runs: Vec<Declaration<'schemas>>,
    required: BTreeSet<Entry>,
}

fn declarations<'schemas>(
    kind: &file::Storage,
    range: &RangeInclusive<u32>,
    schemas: &'schemas [(RangeInclusive<u32>, Option<Sources>)],
    admit: &mut Charge,
) -> Result<Selection<'schemas>, StoreError> {
    if !matches!(
        kind,
        file::Storage::Snapshot(Entry::Index(_)) | file::Storage::Changes(Entry::Index(_))
    ) {
        return Err(StoreError::InvalidTag);
    }
    let point = if matches!(kind, file::Storage::Snapshot(_)) {
        *range.start()
    } else {
        let Some(point) = range.start().checked_sub(1) else {
            return Err(StoreError::MalformedPage);
        };
        point
    };
    let points = range.clone();
    let from = schemas.partition_point(|(run, _)| *run.end() < point);
    let to = schemas.partition_point(|(run, _)| run.start() <= points.end());
    let selected = schemas.get(from..to).ok_or(StoreError::MissingMetadata { block: point })?;
    let mut runs = Vec::new();
    admit.reserve(&mut runs, selected.len())?;
    for (run, schema) in selected {
        let start = (*run.start()).max(point);
        let end = (*run.end()).min(*points.end());
        runs.push(Declaration { blocks: start..=end, sources: schema.as_ref() });
    }
    let mut end: Option<u32> = None;
    let mut required = BTreeSet::new();
    for Declaration { blocks: source, sources: declaration } in &runs {
        #[expect(
            clippy::disallowed_methods,
            reason = "the first schema run starts at the point; every other starts after the previous run's end"
        )]
        let next = end.map_or(Some(point), |end| end.checked_add(1));
        if next.as_ref() != Some(source.start()) {
            return Err(StoreError::MissingMetadata { block: point });
        }
        end = Some(*source.end());
        if source.end() >= points.start() && declaration.is_none() {
            return Err(StoreError::UnknownIndex { block: (*source.start()).max(*points.start()) });
        }
        for (declared, _) in declaration
            .iter()
            .flat_map(|sources| sources.iter())
            .filter(|(_, (_, positions))| !positions.is_empty())
        {
            if !required.contains(declared) {
                admit.grow(declared.encoded_size() + availability::tree_bytes::<Entry>(2)?)?;
                let _ = required.insert(declared.clone());
            }
        }
    }
    if end != Some(*points.end()) {
        return Err(StoreError::MissingMetadata { block: point });
    }
    runs.dedup_by(merge);
    Ok(Selection { runs, required })
}

/// A block range and the sources declared over it.
pub(crate) struct Declaration<'sources> {
    blocks: RangeInclusive<u32>,
    sources: Option<&'sources Sources>,
}

/// Joins `next` into `previous` when both declare one membership, ending where `next` ends.
fn merge(next: &mut Declaration<'_>, previous: &mut Declaration<'_>) -> bool {
    if !same(previous.sources, next.sources) {
        return false;
    }
    previous.blocks = *previous.blocks.start()..=*next.blocks.end();
    true
}

/// Whether a key is in its parent's membership before the folded blocks.
#[derive(Debug, Clone, Copy)]
pub(crate) enum Presence {
    /// The key is not a member.
    Absent,
    /// The key is a member.
    Present,
}

/// What one key's membership fold in one plan reads and where it emits its rows.
struct KeyFold<'fold, 'sources> {
    /// The plan's declarations in block order.
    schemas: &'fold [Declaration<'sources>],
    /// The plan's changed blocks.
    points: &'fold RangeInclusive<u32>,
    /// The storage entry of the key.
    entry: &'fold Entry,
    /// The full storage key.
    key: &'fold [u8],
    /// Receives the encoded membership rows.
    output: &'fold mut Vec<Row>,
    /// Admits the bytes the rows and the workspace grow by.
    admit: &'fold mut Charge,
    /// The representative domains of the declaration runs and their boundary comparisons.
    domains: Option<&'fold membership::Domains>,
}

/// One key's membership fold in one plan: its presence after the folded blocks, the latest
/// block's write, and the plan's current declaration.
struct Folded {
    present: bool,
    written: Option<(u32, bool)>,
    selected: usize,
}

impl Folded {
    pub(crate) fn new(presence: Presence) -> Self {
        Self { present: matches!(presence, Presence::Present), written: None, selected: 0 }
    }

    /// Folds the key's write of `block`, which leaves it as `presence` says; a write of a later
    /// block emits every earlier transition. Writes up to `point` set the parent presence.
    fn write(
        &mut self,
        block: u32,
        presence: Presence,
        point: u32,
        fold: &mut KeyFold<'_, '_>,
    ) -> Result<(), StoreError> {
        let present = matches!(presence, Presence::Present);
        if block <= point {
            self.present = present;
            return Ok(());
        }
        if !fold.points.contains(&block) {
            return Ok(());
        }
        if let Some((written, _)) = self.written
            && written != block
        {
            self.written(fold)?;
        }
        self.written = Some((block, present));
        Ok(())
    }

    /// Ends the key, emitting its remaining transitions.
    fn end(&mut self, fold: &mut KeyFold<'_, '_>) -> Result<(), StoreError> {
        self.written(fold)?;
        self.boundaries(None, fold)
    }

    /// Emits the boundaries before the latest written block, then that block's transition.
    fn written(&mut self, fold: &mut KeyFold<'_, '_>) -> Result<(), StoreError> {
        let Some((block, present)) = self.written.take() else { return Ok(()) };
        self.boundaries(Some(block), fold)?;
        self.event(block, Some(present), fold)
    }

    /// Emits each declaration boundary of the fold's points before `before`.
    fn boundaries(
        &mut self,
        before: Option<u32>,
        fold: &mut KeyFold<'_, '_>,
    ) -> Result<(), StoreError> {
        while let Some(start) = fold
            .schemas
            .get(self.selected + 1)
            .map(|row| *row.blocks.start())
            .filter(|block| fold.points.contains(block))
            && before.is_none_or(|before| start < before)
        {
            self.event(start, None, fold)?;
        }
        Ok(())
    }

    /// Selects the first declaration run that reaches `block`.
    fn select(&mut self, schemas: &[Declaration<'_>], block: u32) {
        loop {
            let run = schemas.get(self.selected).expect("a declaration covers every folded block");
            if *run.blocks.end() >= block {
                break;
            }
            self.selected += 1;
        }
    }

    /// Emits the membership transition of one block's write or declaration boundary.
    fn event(
        &mut self,
        block: u32,
        write: Option<bool>,
        fold: &mut KeyFold<'_, '_>,
    ) -> Result<(), StoreError> {
        let KeyFold { schemas, entry: source, key, admit, points: _, output, domains } = fold;
        let entry = *source;
        // reason: the caller derives membership only from main storage entries.
        let Entry::Main(prefix) = entry else {
            unreachable!("a membership source is main storage")
        };
        let Some(suffix) = key.strip_prefix(prefix.bytes()) else {
            return Err(StoreError::UnexpectedKey);
        };
        let before = self.present;
        if let Some(present) = write {
            self.present = present;
        }
        let previous = self.selected;
        self.select(schemas, block);
        if let Some(domains) = domains {
            let before_declared = declared_at(schemas, previous, entry);
            let after_declared = declared_at(schemas, self.selected, entry);
            let before = if before { Presence::Present } else { Presence::Absent };
            let after = if self.present { Presence::Present } else { Presence::Absent };
            let boundary =
                if previous != self.selected { domains.boundary(self.selected) } else { None };
            let transition = membership::Transition {
                entry,
                key,
                block,
                before: domains.state(previous, before_declared, before),
                after: domains.state(self.selected, after_declared, after),
                boundary,
                written: write.is_some(),
            };
            return transition.rows(admit, output);
        }
        if before == self.present && previous == self.selected {
            return Ok(());
        }
        let mut scratch = admit.split(0);
        let before = if before {
            declared_members(schemas, previous, entry, key, &mut scratch)?
        } else {
            BTreeSet::new()
        };
        let next = if self.present {
            declared_members(schemas, self.selected, entry, key, &mut scratch)?
        } else {
            BTreeSet::new()
        };
        for (keys, present) in [(before.difference(&next), false), (next.difference(&before), true)]
        {
            for (_, member) in keys {
                let term = (*member, entry, suffix);
                let bytes = term.encoded_size();
                if output.len() == output.capacity() {
                    grow_rows(output, &mut scratch, admit)?;
                }
                admit.grow(bytes)?;
                let mut encoded = Vec::with_capacity(bytes);
                term.encode_to(&mut encoded);
                output.push(Row {
                    key: encoded,
                    block,
                    value: if present {
                        Some(shukuzo_core::merkle::StorageBytes::inline(Vec::new()))
                    } else {
                        None
                    },
                });
            }
        }
        Ok(())
    }
}

/// The source declaration of `entry` in run `at`, if the run declares one.
/// The members `key` has under the declaration of run `at`, none where that run does not declare
/// `entry`.
fn declared_members<'key>(
    schemas: &[Declaration<'_>],
    at: usize,
    entry: &Entry,
    key: &'key [u8],
    admit: &mut Charge,
) -> Result<Members<'key>, StoreError> {
    match declared_at(schemas, at, entry) {
        Some((schema, positions)) => members_in(schema, positions, key, admit),
        None => Ok(BTreeSet::new()),
    }
}

fn declared_at<'sources>(
    schemas: &[Declaration<'sources>],
    at: usize,
    entry: &Entry,
) -> Option<&'sources (Arc<Storage>, Vec<usize>)> {
    let run = schemas.get(at).expect("a folded declaration index is in range");
    run.sources.and_then(|sources| sources.get(entry))
}

/// Doubles the capacity of a full row vector after admitting the bytes it needs.
fn grow_rows(
    output: &mut Vec<Row>,
    scratch: &mut Charge,
    admit: &mut Charge,
) -> Result<(), StoreError> {
    let previous = output.capacity();
    let capacity = previous.max(2).checked_mul(2).ok_or(StoreError::SizeOverflow)?;
    // The old allocation overlaps the new one only during this scratch fold.
    scratch.grow(previous * size_of::<Row>())?;
    admit.reserve(output, capacity - output.len())?;
    Ok(())
}

pub(crate) fn ranges(
    schemas: &[(RangeInclusive<u32>, Option<Sources>)],
) -> Vec<RangeInclusive<u32>> {
    let mut ranges: Vec<RangeInclusive<u32>> = Vec::new();
    for (range, schema) in schemas {
        if schema.is_none() {
            continue;
        }
        if let Some(previous) = ranges.last_mut()
            && previous.end().checked_add(1).as_ref() == Some(range.start())
        {
            *previous = *previous.start()..=*range.end();
        } else {
            ranges.push(range.clone());
        }
    }
    ranges
}

/// One stored extrinsic body and where it lies.
#[derive(Clone, Copy)]
pub(crate) struct Body<'body> {
    /// The encoded extrinsic.
    pub encoded: &'body [u8],
    /// The block that holds it.
    pub block: u32,
    /// Its position in the block's body.
    pub position: u32,
}

/// Emits one stored body's index row for each matching index, reading its signed account once; a
/// body without one has none. Stops when the receiver returns false.
pub(crate) fn bodies_of(
    users: &[usize],
    indexes: &[&Entry],
    extension: &Extension,
    table: Option<&Table>,
    body: &Body<'_>,
    admit: &mut Charge,
    emit: &mut dyn FnMut(usize, Row) -> Result<bool, StoreError>,
) -> Result<bool, StoreError> {
    let Body { encoded, block, position } = *body;
    let Some(table) = table else { return Ok(true) };
    // reason: a finalized block's body is valid, so a preamble or address the metadata's
    // declaration does not decode, such as a newer extrinsic version, names no account rather
    // than refusing the block.
    let account = match table.signed_account(encoded, admit) {
        Ok(Some(account)) => account,
        Ok(None) => return Ok(true),
        Err(error) if error.kind() == shukuzo_core::error::ErrorKind::Source => return Ok(true),
        Err(error) => return Err(StoreError::from(error).reservation()),
    };
    // reason: Table::signed_account returns an account only under an accepted declaration.
    let (_, path) = table.account().expect("an accepted declaration names its account");
    let mut position_buffer = [0_u8; COMPACT_LEN];
    let mut cursor = position_buffer.as_mut_slice();
    Compact(position).encode_to(&mut cursor);
    let used = COMPACT_LEN - cursor.len();
    let encoded_position =
        position_buffer.get(..used).expect("a compact position fits its five bytes");
    let term = (account, Entry::Extrinsics, encoded_position);
    let bytes = term.encoded_size();
    for &user in users {
        let index = indexes.get(user).expect("a user position names a declared index");
        let Entry::Index(index_path) = index else { return Err(StoreError::UnsupportedEntry) };
        if extension.index_path(path) == extension.index_path(index_path) {
            admit.grow(bytes + 3 * size_of::<Row>())?;
            let mut key = Vec::with_capacity(bytes);
            term.encode_to(&mut key);
            if !emit(
                user,
                Row {
                    key,
                    block,
                    value: Some(shukuzo_core::merkle::StorageBytes::inline(Vec::new())),
                },
            )? {
                return Ok(false);
            }
        }
    }
    Ok(true)
}

/// The event entry of each declaration over `blocks` that can hold an occurrence under `index`:
/// a source declared without key positions, its storage, and the type ids of the index's type.
type Events<'declarations> = Vec<Event<'declarations>>;

/// One declaration's event entry and the type ids of an index's type in its storage.
struct Event<'declarations> {
    blocks: RangeInclusive<u32>,
    entry: &'declarations Entry,
    storage: &'declarations Storage,
    types: BTreeSet<u32>,
}

fn events<'declarations>(
    index: &Entry,
    extension: &Extension,
    declarations: &'declarations [(RangeInclusive<u32>, Option<Sources>)],
    blocks: &RangeInclusive<u32>,
    admit: &mut Charge,
) -> Result<Events<'declarations>, StoreError> {
    let Entry::Index(path) = index else { return Err(StoreError::UnsupportedEntry) };
    let mut events = Vec::new();
    let from = declarations.partition_point(|(range, _)| range.end() < blocks.start());
    let to = declarations.partition_point(|(range, _)| range.start() <= blocks.end());
    let selected =
        declarations.get(from..to).ok_or(StoreError::MissingMetadata { block: *blocks.start() })?;
    for (range, sources) in selected {
        let range = (*range.start()).max(*blocks.start())..=(*range.end()).min(*blocks.end());
        let Some((entry, (storage, _))) =
            sources.iter().flatten().find(|(_, (_, positions))| positions.is_empty())
        else {
            continue;
        };
        let mut types = BTreeSet::new();
        for ty in &storage.types().registry().types {
            if extension.index_path(&ty.ty.path) == path {
                admit.grow(availability::tree_bytes::<u32>(2)?)?;
                let _ = types.insert(ty.id);
            }
        }
        admit.grow(3 * size_of::<Event<'_>>())?;
        events.push(Event { blocks: range, entry, storage: storage.as_ref(), types });
    }
    Ok(events)
}

struct Occurrences<'declarations> {
    events: Arc<[Events<'declarations>]>,
    /// Each metadata's scan of its event records, reporting the types of every index its event
    /// entry is declared for, and which pallet indices wrap keyed events.
    scanners: BTreeMap<[u8; METADATA_HASH_LEN], (Program, [bool; PALLET_COUNT])>,
    compilation: Charge,
}

impl<'declarations> Occurrences<'declarations> {
    /// The scan of one metadata's event records, compiled on first use.
    fn scanner(
        &mut self,
        storage: &Storage,
    ) -> Result<&mut (Program, [bool; PALLET_COUNT]), StoreError> {
        // reason: each metadata's selected event storage has the same EventRecord root.
        match self.scanners.entry(storage.metadata()) {
            std::collections::btree_map::Entry::Occupied(entry) => Ok(entry.into_mut()),
            std::collections::btree_map::Entry::Vacant(entry) => {
                let mut compilation = self.compilation.split(0);
                let keyed = crate::schema::events::keyed(
                    storage.types().registry(),
                    storage.info().value_id,
                )?;
                // Every index declared over this metadata's events: an index reads only the
                // values of its own types, so one scan serves each set of them.
                let mut reported = BTreeSet::new();
                for event in self.events.iter().flatten() {
                    if event.storage.metadata() == storage.metadata() {
                        compilation
                            .grow(availability::tree_bytes::<u32>(2 * event.types.len())?)?;
                        reported.extend(event.types.iter().copied());
                    }
                }
                // reason: reported types can expand packed bytes and compact newtypes into walks
                // absent from the whole-root program.
                let program =
                    Program::scanner_item(storage.types(), 0, &reported, &mut compilation)?;
                let node = availability::tree_bytes::<(
                    [u8; METADATA_HASH_LEN],
                    (Program, [bool; PALLET_COUNT]),
                )>(2)?;
                compilation.grow(node)?;
                let retained = program.size().checked_add(node).ok_or(StoreError::SizeOverflow)?;
                self.compilation.absorb(compilation.split(retained));
                Ok(entry.insert((program, keyed)))
            }
        }
    }

    fn values(
        &mut self,
        eligible: &[usize],
        entry: &Entry,
        block: u32,
        value: &[u8],
        admit: &mut Charge,
        emit: &mut dyn FnMut(usize, Row) -> Result<bool, StoreError>,
    ) -> Result<bool, StoreError> {
        admit.grow(eligible.len() * 3 * size_of::<(usize, &Storage, &BTreeSet<u32>)>())?;
        let events = Arc::clone(&self.events);
        let mut wanted: Vec<(usize, &'declarations Storage, &BTreeSet<u32>)> = Vec::new();
        for &at in eligible {
            let declared = events.get(at).expect("an eligible position names a declared index");
            if let Some(event) =
                declared.iter().find(|event| event.blocks.contains(&block) && event.entry == entry)
            {
                wanted.push((at, event.storage, &event.types));
            }
        }
        while let Some((_, storage, _)) = wanted.first().copied() {
            // reason: indices declared by one metadata share its storage; each metadata decodes once.
            admit.grow(wanted.len() * 6 * size_of::<(usize, &Storage, &BTreeSet<u32>)>())?;
            let (decoding, rest): (Vec<_>, Vec<_>) = wanted
                .into_iter()
                .partition(|(_, other, _)| other.metadata() == storage.metadata());
            wanted = rest;
            let mut input = value;
            let count = Compact::<u32>::decode(&mut input)?.0;
            let (scanner, keyed) = self.scanner(storage)?;
            let mut walk = admit.split(0);
            // claim(closure-block): `Program::scan` takes a callback run per event record, not an iterator adapter
            let decoded = scanner.scan(&mut input, count, &mut walk, |position, record, found| {
                let Some((buffer, used)) = event_suffix(record, keyed, position) else {
                    // claim(closure-control-flow): the callback returns for a record no index keys
                    return ControlFlow::Continue(());
                };
                let suffix = buffer.get(..used).expect("a compact position fits its suffix");
                let event = EventRecord { entry, block, record, found, suffix };
                match emit_decoded(&decoding, &event, admit, emit) {
                    Ok(true) => ControlFlow::Continue(()),
                    Ok(false) => ControlFlow::Break(Ok(())),
                    Err(error) => ControlFlow::Break(Err(error)),
                }
            });
            if let Ok(ControlFlow::Break(stop)) = decoded {
                return stop.map(|()| false);
            }
            // An event its metadata does not decode ends the value's occurrences: the chain wrote
            // the value, so the events before it keep their rows and the rest have none.
            if let Err(error) = decoded
                && error.kind() != shukuzo_core::error::ErrorKind::Source
            {
                return Err(StoreError::from(error).reservation());
            }
        }
        Ok(true)
    }
}

/// The key suffix of a keyed event, its pallet index, variant index and extrinsic position, with
/// the bytes it uses; `None` for an event no index keys.
fn event_suffix(
    record: &[u8],
    keyed: &[bool; PALLET_COUNT],
    position: u32,
) -> Option<([u8; EVENT_SUFFIX_LEN], usize)> {
    // reason: schema::events selects records whose phase is `ApplyExtrinsic(u32)` at
    // index 0 or a unit variant, and a keyed event variant wraps one variant type, so
    // a keyed event's first two bytes are its pallet and variant indices.
    let skip = if record.first() == Some(&0) { 5 } else { 1 };
    let event = record.get(skip..).expect("a record holds its phase and event");
    let (&pallet, rest) = event.split_first().expect("a record holds its event");
    if keyed.get(usize::from(pallet)) != Some(&true) {
        return None;
    }
    let (&variant, _) = rest.split_first().expect("a keyed event holds its variant index");
    let mut suffix = [0_u8; EVENT_SUFFIX_LEN];
    let mut cursor = suffix.as_mut_slice();
    (pallet, variant, Compact(position)).encode_to(&mut cursor);
    let used = EVENT_SUFFIX_LEN - cursor.len();
    Some((suffix, used))
}

/// One event record of a stored events value, as the index rows of its members need it.
#[derive(Clone, Copy)]
struct EventRecord<'record> {
    /// The entry of the events value.
    entry: &'record Entry,
    /// The block whose events hold the record.
    block: u32,
    /// The encoded record.
    record: &'record [u8],
    /// The type ids the record's values decode as, with their byte ranges in `record`.
    found: &'record [(u32, core::ops::Range<usize>)],
    /// The key suffix the record's position gives its rows.
    suffix: &'record [u8],
}

/// Sends every row of one event record to `emit`, for each decoding index, its members the
/// values of the index's types, none nested in another. False when `emit` stopped.
fn emit_decoded(
    decoding: &[(usize, &Storage, &BTreeSet<u32>)],
    event: &EventRecord<'_>,
    admit: &mut Charge,
    emit: &mut dyn FnMut(usize, Row) -> Result<bool, StoreError>,
) -> Result<bool, StoreError> {
    let EventRecord { entry, block, record, found, suffix } = *event;
    for (at, _, types) in decoding {
        // A value of the index's type is not searched further for that index.
        let mut members = BTreeSet::new();
        let mut end = None;
        for (id, range) in found {
            if !types.contains(id) || end.is_some_and(|end| range.start < end) {
                continue;
            }
            end = Some(range.end);
            let member =
                record.get(range.clone()).expect("a reported range lies inside its record");
            admit.grow(availability::tree_bytes::<&[u8]>(1)?)?;
            let _ = members.insert(member);
        }
        for member in members {
            let bytes = (member, entry, suffix).encoded_size() + 3 * size_of::<Row>();
            admit.grow(bytes)?;
            let key = (member, entry, suffix).encode();
            if !emit(
                *at,
                Row {
                    key,
                    block,
                    value: Some(shukuzo_core::merkle::StorageBytes::inline(Vec::new())),
                },
            )? {
                return Ok(false);
            }
        }
    }
    Ok(true)
}

/// Whether two declarations derive one membership from the same keys. The event entry, declared
/// without key positions, contributes no membership, so a change of its type alone keeps it.
fn same(left: Option<&Sources>, right: Option<&Sources>) -> bool {
    match (left, right) {
        (Some(left), Some(right)) => {
            let mut left = left.iter().filter(|(_, (_, positions))| !positions.is_empty());
            let mut right = right.iter().filter(|(_, (_, positions))| !positions.is_empty());
            loop {
                match (left.next(), right.next()) {
                    (
                        Some((left, (left_schema, left_positions))),
                        Some((right, (right_schema, right_positions))),
                    ) if left == right
                        && left_positions == right_positions
                        && left_schema.compatible(right_schema) => {}
                    (None, None) => return true,
                    _ => return false,
                }
            }
        }
        (None, None) => true,
        (Some(_), None) | (None, Some(_)) => false,
    }
}

type Members<'key> = BTreeSet<([u8; COMPACT_LEN], &'key [u8])>;

/// Distinct member bytes in the canonical term key order, borrowed from the complete storage key.
fn members_in<'key>(
    schema: &Storage,
    positions: &[usize],
    key: &'key [u8],
    admit: &mut Charge,
) -> Result<Members<'key>, StoreError> {
    admit.grow(
        3 * schema.info().keys.len().max(4)
            * size_of::<frame_decode::storage::StorageKeyPart<u32>>(),
    )?;
    let mut cursor = key;
    let mut members = BTreeSet::new();
    // A key its metadata does not decode, such as one a hasher migration left behind, holds no
    // member: the chain wrote it, so it is kept, and no index row names it.
    let parts =
        match decode_storage_key_with_info(&mut cursor, schema.info(), schema.types().registry()) {
            Ok(parts) if cursor.is_empty() => parts,
            Ok(_) | Err(_) => return Ok(members),
        };
    for &position in positions {
        // reason: pruning selects reversible FRAME key parts after the fixed 32-byte entry prefix.
        let part = parts.parts().nth(position).expect("a selected position names a key part");
        let range = part.value().expect("a selected key part is reversible").range();
        let member = key.get(range).expect("a key part's range lies inside its key");
        let Ok(length) = u32::try_from(member.len()) else { return Err(StoreError::KeyTooLong) };
        let mut prefix = [0; COMPACT_LEN];
        Compact(length).encode_to(&mut &mut prefix[..]);
        // reason: SCALE Compact<u32> length words are prefix-free, so zero padding preserves encoded key order.
        admit.grow(availability::tree_bytes::<([u8; COMPACT_LEN], &[u8])>(2)?)?;
        let _ = members.insert((prefix, member));
    }
    Ok(members)
}

#[cfg(test)]
pub(crate) mod tests;
