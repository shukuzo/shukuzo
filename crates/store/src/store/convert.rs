//! One-time conversion of a published version-11 store (chain 11, state 3) to release format 1.
//!
//! Runs under the store directory lock before ordinary admission, only on writable opens. Reads
//! and validates the source databases and side files read-only before mutating any file on disk,
//! writes `state.redb` in redb key order to a private staging file inside `pending/` and replaces
//! `state.redb` atomically, renames `block-times` to `block-times-1`, cleans retired directories
//! and node-owned side files, and applies all chain database updates in one durable redb write
//! transaction that publishes `version[()] = 1` last.

use core::ops::RangeInclusive;
use std::collections::BTreeSet;
use std::fs;
use std::io::ErrorKind;
use std::path::Path;
use std::time::Instant;

use parity_scale_codec::{Decode as _, DecodeAll as _};
use redb::{
    ReadOnlyDatabase, ReadTransaction, ReadableDatabase as _, ReadableTable as _, TableDefinition,
    TableHandle as _, WriteTransaction,
};
use shukuzo_core::merkle::Entry;
use sp_storage::well_known_keys;

use crate::chain::Persisted;
use crate::error::{self, VersionedArtifact};
use crate::file::{self, Kind, Storage};
use crate::import::index::identity;
use crate::pruning::Pruning;
use crate::state::flat;
use crate::store::admission::{self, Roots};
use crate::store::{self, Stored, block_times, counts, view};
use crate::{StoreError, code, ethereum, execution, format, metrics, runtime, sync};

/// Version-11 Index catalogue revision retired during conversion.
const SOURCE_INDEX: u8 = 2;
/// Legacy Index catalogue revision retired during conversion.
const SOURCE_LEGACY_INDEX: u8 = 1;
/// Retired `metadata` keys dropped during the 11 -> 1 chain transaction.
const RETIRED_METADATA: [u8; 5] = [0, 1, 11, 14, 18];
/// Private staging filename for the ordered state database rewrite inside `pending/`.
const STATE_STAGING: &str = "state.redb.mig";
/// Source slot filename renamed to `block-times-1`.
const SOURCE_SLOTS: &str = "block-times";
/// Character length of a 32-byte lowercase hex checkpoint directory name under `executions/`.
const HEX_HASH_LEN: usize = 64;

const STATE_METADATA_V3: TableDefinition<'_, u8, u32> = TableDefinition::new("state_metadata");
const CODE_V11: TableDefinition<'_, u32, Option<[u8; code::HASH_BYTES]>> =
    TableDefinition::new("code/1");
const HEAPPAGES_V11: TableDefinition<'_, u32, Option<u64>> = TableDefinition::new("heappages/1");
const ETHEREUM_V11: ethereum::OccurrenceTable = TableDefinition::new("ethereum/3");
const RUNTIMES_V11: TableDefinition<'_, [u8; code::HASH_BYTES], &[u8]> =
    TableDefinition::new("runtimes/3");
const DURATIONS_V11: TableDefinition<'_, [u8; code::HASH_BYTES], &[u8]> =
    TableDefinition::new("slot-durations/1");
const DECLARATIONS_V11: code::declared::Declarations = TableDefinition::new("declarations/1");
const EXECUTED_V11: TableDefinition<'_, u32, u32> = TableDefinition::new("executed");
const RAW_PENDING_V11: TableDefinition<'_, (Stored<Kind>, u32), store::RawRecord> =
    TableDefinition::new("pending");

const MAIN_HEAD_RAW: TableDefinition<'_, flat::MainKey, Stored<flat::Row<'static>>> =
    TableDefinition::new("head");
const MAIN_GRAVES_RAW: TableDefinition<'_, flat::MainKey, Stored<flat::History<'static>>> =
    TableDefinition::new("graves");
const CHILD_HEAD_RAW: TableDefinition<'_, flat::ChildKey, Stored<flat::Row<'static>>> =
    TableDefinition::new("child_head");
const CHILD_GRAVES_RAW: TableDefinition<'_, flat::ChildKey, Stored<flat::History<'static>>> =
    TableDefinition::new("child_graves");

/// Writable-open conversion context supplied by admission callers.
pub(crate) struct Writable<'side> {
    pub effects: sync::Effects,
    pub side: Option<&'side mut dyn FnMut() -> Result<(), StoreError>>,
}

/// Which version of `state.redb` was found during pre-flight validation.
#[derive(Clone, Copy, PartialEq, Eq)]
enum StateLayout {
    SourceV3,
    ReplacedV1,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum SlotAction {
    Rename,
    AlreadyRenamed,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum TablePresence {
    Present,
    Absent,
}

struct CheckedSource {
    chain: Persisted,
    pruning: Pruning,
    state_layout: StateLayout,
    slots: SlotAction,
    executed: TablePresence,
    pending: TablePresence,
}

/// Converts a published version-11 store at `directory` to release format 1 in place.
///
/// The caller holds the exclusive directory lock and has verified `version` is absent and
/// `metadata[0] == 11`. On return `store.redb`, `state.redb`, `block-times-1` and any node-owned
/// side files are durably in release format 1, ready for ordinary format-1 admission.
pub(crate) fn convert(
    directory: &Path,
    cache_bytes: u64,
    writable: Writable<'_>,
) -> Result<(), StoreError> {
    let started = now();
    let Writable { effects, side } = writable;
    let writes = metrics::Writes::build(effects)?;

    let (source, state_db) = validate_source(directory, cache_bytes)?;

    let source_state_version = match source.state_layout {
        StateLayout::SourceV3 => format::SOURCE_STATE,
        StateLayout::ReplacedV1 => format::STATE,
    };
    log::info!(
        "Converting store={} state={} to={}",
        format::SOURCE_STORE,
        source_state_version,
        format::STORE,
    );

    publish_state(directory, cache_bytes, &writes, source.state_layout, state_db)?;
    side_files(directory, effects, source.slots, side)?;
    let indexes_removed = chain(directory, cache_bytes, &writes, &source)?;

    log::info!(
        "Converted store={} state={} indexes_removed={indexes_removed} elapsed_ms={}",
        format::STORE,
        format::STATE,
        now().saturating_duration_since(started).as_millis(),
    );
    Ok(())
}

fn now() -> Instant {
    #[expect(
        clippy::disallowed_methods,
        reason = "the one-time conversion logs its elapsed duration in milliseconds"
    )]
    let instant = Instant::now();
    instant
}

/// Validates the version-11 source read-only before touching disk. Returns the validated summary
/// together with the open read-only state handle (closing the chain reader first so state copy
/// holds only two redb handles).
fn validate_source(
    directory: &Path,
    cache_bytes: u64,
) -> Result<(CheckedSource, ReadOnlyDatabase), StoreError> {
    admission::owned_directories(directory)?;

    let main = store::database(directory);
    let chain_db = admission::read_only(&main, cache_bytes, Roots::Opening)?;
    let chain_read = chain_db.begin_read()?;

    let (executed, pending) = require_v11_chain(&chain_read)?;

    let chain_row =
        chain_read.open_table(store::CHAIN)?.get(0)?.ok_or(StoreError::MissingRecord)?;
    let persisted = Persisted::read(chain_row.value())?;
    drop(chain_row);

    let pruning_row =
        chain_read.open_table(store::PRUNING)?.get(0)?.ok_or(StoreError::MissingRecord)?;
    let pruning = Pruning::decode_source(pruning_row.value())?;
    drop(pruning_row);

    let chain_id =
        chain_read.open_table(store::STORE_ID)?.get(())?.ok_or(StoreError::MissingRecord)?.value();

    let state_path = directory.join(view::FILE);
    let state_db = admission::read_only(&state_path, cache_bytes, Roots::Opening)?;
    let state_read = state_db.begin_read()?;
    let state_layout = require_source_state(&state_read, &chain_id)?;
    drop(state_read);

    drop(chain_read);
    drop(chain_db);

    execution::admit_directory(directory, Roots::Opening)?;
    let slots = check_slots(directory)?;

    Ok((
        CheckedSource { chain: persisted, pruning, state_layout, slots, executed, pending },
        state_db,
    ))
}

/// Checks `metadata[0] == 11`, refuses `runtime-metadata/1`, and records whether retired P59
/// tables `executed` / `pending` exist.
fn require_v11_chain(read: &ReadTransaction) -> Result<(TablePresence, TablePresence), StoreError> {
    let version = read
        .open_table(store::METADATA)
        .map_err(|failure| store::required(store::METADATA.name(), failure))?
        .get(0)?
        .map(|row| row.value());
    if version != Some(format::SOURCE_STORE) {
        return Err(match version {
            Some(found) => StoreError::UnsupportedSourceVersion { found },
            None => StoreError::UnsupportedVersion { found: None, opens: format::STORE },
        });
    }
    match read.open_table(runtime::METADATA_IDENTITIES) {
        Ok(_) => {
            return Err(StoreError::UnsupportedDerivedTable {
                name: String::from(runtime::METADATA_IDENTITIES.name()),
            });
        }
        Err(redb::TableError::TableDoesNotExist(_)) => {}
        Err(failure) => {
            return Err(store::required(runtime::METADATA_IDENTITIES.name(), failure));
        }
    }
    let executed = optional_table(read, EXECUTED_V11)?;
    let pending = optional_table(read, RAW_PENDING_V11)?;
    Ok((executed, pending))
}

fn optional_table<K: redb::Key + 'static, V: redb::Value + 'static>(
    read: &ReadTransaction,
    table: TableDefinition<'_, K, V>,
) -> Result<TablePresence, StoreError> {
    match read.open_table(table) {
        Ok(_) => Ok(TablePresence::Present),
        Err(redb::TableError::TableDoesNotExist(_)) => Ok(TablePresence::Absent),
        Err(failure) => Err(store::required(table.name(), failure)),
    }
}

/// Validates `state.redb` as either original version 3 (`state_metadata[0] == 3`) or an already
/// replaced version 1 (`version[()] == 1`) from an interrupted conversion, requiring a matching
/// `store_identity`.
fn require_source_state(
    read: &ReadTransaction,
    chain_id: &[u8; store::STORE_ID_BYTES],
) -> Result<StateLayout, StoreError> {
    let layout = match read.open_table(store::VERSION) {
        Ok(table) => {
            let version = table.get(())?.map(|row| row.value());
            if version != Some(format::STATE) {
                return Err(StoreError::UnsupportedVersion {
                    found: version,
                    opens: format::STATE,
                });
            }
            store::open_state_tables(read)?;
            StateLayout::ReplacedV1
        }
        Err(redb::TableError::TableDoesNotExist(_)) => {
            let version = read
                .open_table(STATE_METADATA_V3)
                .map_err(|failure| store::required(STATE_METADATA_V3.name(), failure))?
                .get(0)?
                .map(|row| row.value());
            if version != Some(format::SOURCE_STATE) {
                return Err(StoreError::UnsupportedVersion {
                    found: version,
                    opens: format::SOURCE_STATE,
                });
            }
            StateLayout::SourceV3
        }
        Err(failure) => return Err(store::required(store::VERSION.name(), failure)),
    };

    let state_id =
        read.open_table(store::STORE_ID)?.get(())?.ok_or(StoreError::MissingRecord)?.value();
    if &state_id != chain_id {
        return Err(StoreError::RecordMismatch);
    }
    Ok(layout)
}

/// Checks `block-times` vs `block-times-1`: old only means rename, new only means retry after
/// rename, both or neither is an error.
fn check_slots(directory: &Path) -> Result<SlotAction, StoreError> {
    let old = directory.join(SOURCE_SLOTS);
    let new = directory.join(block_times::FILE);
    let old_present = regular_if_present(&old)?;
    let new_present = regular_if_present(&new)?;
    match (old_present, new_present) {
        (true, false) => Ok(SlotAction::Rename),
        (false, true) => Ok(SlotAction::AlreadyRenamed),
        (true, true) => Err(StoreError::UnexpectedEntry { name: store::named(&new) }),
        (false, false) => Err(StoreError::MissingEntry { name: store::named(&old) }),
    }
}

fn regular_if_present(path: &Path) -> Result<bool, StoreError> {
    match fs::symlink_metadata(path) {
        Ok(meta) if meta.is_file() => Ok(true),
        Ok(_) => Err(StoreError::MistypedEntry { name: store::named(path) }),
        Err(failure) if failure.kind() == ErrorKind::NotFound => Ok(false),
        Err(failure) => Err(error::access(path)(failure)),
    }
}

/// Streams all nine data tables of `state.redb` in key order into a fresh sibling database inside
/// `pending/`, writes `version[()] = 1`, commits durably, atomically replaces `state.redb` and
/// synchronizes both directories. On retry after replacement, cleans stale staging and syncs.
fn publish_state(
    directory: &Path,
    cache_bytes: u64,
    writes: &metrics::Writes,
    layout: StateLayout,
    source_db: ReadOnlyDatabase,
) -> Result<(), StoreError> {
    let pending = directory.join("pending");
    let staging = pending.join(STATE_STAGING);
    if layout == StateLayout::ReplacedV1 {
        drop(source_db);
        if store::discarded(&staging)? {
            sync::directory(writes.effects, &pending);
            writes.directory_syncs.inc();
        }
        sync::directory(writes.effects, directory);
        writes.directory_syncs.inc();
        return Ok(());
    }

    let state_started = now();
    fs::create_dir_all(&pending).map_err(error::access(&pending))?;
    if store::discarded(&staging)? {
        sync::directory(writes.effects, &pending);
        writes.directory_syncs.inc();
    }

    let state_path = directory.join(view::FILE);
    let state_writes = writes.database("state");
    let destination_db = store::created(
        &staging,
        staging.clone(),
        &store::builder(cache_bytes),
        state_writes.clone(),
    )?;

    let source_read = source_db.begin_read()?;
    let destination_write = destination_db.begin_write()?;
    let _ = destination_write.open_table(store::VERSION)?.insert((), format::STATE)?;

    let mut rows: u64 = 0;
    rows += copy_table(&source_read, &destination_write, store::STORE_ID)?;
    rows += copy_table(&source_read, &destination_write, view::APPLIED)?;
    rows += copy_table(&source_read, &destination_write, counts::LIVE)?;
    rows += copy_table(&source_read, &destination_write, MAIN_HEAD_RAW)?;
    rows += copy_table(&source_read, &destination_write, flat::MAIN.values)?;
    rows += copy_table(&source_read, &destination_write, MAIN_GRAVES_RAW)?;
    rows += copy_table(&source_read, &destination_write, CHILD_HEAD_RAW)?;
    rows += copy_table(&source_read, &destination_write, flat::CHILDREN.values)?;
    rows += copy_table(&source_read, &destination_write, CHILD_GRAVES_RAW)?;

    sync::commit(destination_write, &state_writes)?;
    drop(destination_db);
    drop(source_read);
    drop(source_db);

    let bytes = fs::metadata(&staging).map_err(error::access(&staging))?.len();
    fs::rename(&staging, &state_path).map_err(error::access(&state_path))?;
    sync::directory(writes.effects, directory);
    writes.directory_syncs.inc();
    sync::directory(writes.effects, &pending);
    writes.directory_syncs.inc();

    log::info!(
        "Replaced file={} rows={rows} bytes={bytes} elapsed_ms={}",
        view::FILE,
        now().saturating_duration_since(state_started).as_millis(),
    );
    Ok(())
}

/// Streams one table pair in redb key order, dropping each row guard before advancing and
/// creating the destination table even when empty.
fn copy_table<K: redb::Key + 'static, V: redb::Value + 'static>(
    source: &ReadTransaction,
    destination: &WriteTransaction,
    table: TableDefinition<'_, K, V>,
) -> Result<u64, StoreError> {
    let source_table = source.open_table(table)?;
    let mut destination_table = destination.open_table(table)?;
    let mut rows: u64 = 0;
    for row in source_table.iter()? {
        let (key, value) = row?;
        let _ = destination_table.insert(key.value(), value.value())?;
        rows += 1;
    }
    Ok(rows)
}

/// Renames `block-times` to `block-times-1`, cleans retired `nodes/` and `executions/` checkpoint
/// trees (preserving `executions/requests.redb`), syncs parents, and invokes the node-owned side
/// conversion callback when supplied.
fn side_files(
    directory: &Path,
    effects: sync::Effects,
    slots: SlotAction,
    side: Option<&mut dyn FnMut() -> Result<(), StoreError>>,
) -> Result<(), StoreError> {
    if slots == SlotAction::Rename {
        let old = directory.join(SOURCE_SLOTS);
        let new = directory.join(block_times::FILE);
        fs::rename(&old, &new).map_err(error::access(&new))?;
    }
    let nodes = directory.join("nodes");
    match fs::symlink_metadata(&nodes) {
        Ok(meta) if meta.is_dir() => {
            fs::remove_dir_all(&nodes).map_err(error::access(&nodes))?;
        }
        Ok(_) => return Err(StoreError::MistypedEntry { name: store::named(&nodes) }),
        Err(failure) if failure.kind() == ErrorKind::NotFound => {}
        Err(failure) => return Err(error::access(&nodes)(failure)),
    }
    sync::directory(effects, directory);

    remove_retired_executions(directory, effects)?;

    if let Some(side) = side {
        side()?;
    }
    Ok(())
}

/// Removes retired P59 execution checkpoint, seed and retired trees under `executions/`, never
/// touching `executions/requests.redb` or the `executions/` directory itself.
fn remove_retired_executions(directory: &Path, effects: sync::Effects) -> Result<(), StoreError> {
    let executions = directory.join("executions");
    match fs::symlink_metadata(&executions) {
        Ok(meta) if meta.is_dir() => {}
        Ok(_) => return Err(StoreError::MistypedEntry { name: store::named(&executions) }),
        Err(failure) if failure.kind() == ErrorKind::NotFound => return Ok(()),
        Err(failure) => return Err(error::access(&executions)(failure)),
    }
    for entry in fs::read_dir(&executions).map_err(error::access(&executions))? {
        let entry = entry.map_err(error::access(&executions))?;
        let name = entry.file_name();
        let Some(text) = name.to_str() else { continue };
        if !is_retired_execution_dir(text) {
            continue;
        }
        let path = entry.path();
        let meta = fs::symlink_metadata(&path).map_err(error::access(&path))?;
        if !meta.is_dir() {
            return Err(StoreError::MistypedEntry { name: store::named(&path) });
        }
        fs::remove_dir_all(&path).map_err(error::access(&path))?;
    }
    sync::directory(effects, &executions);
    Ok(())
}

fn is_retired_execution_dir(name: &str) -> bool {
    let is_hex_hash = name.len() == HEX_HASH_LEN
        && name.bytes().all(|byte| matches!(byte, b'0'..=b'9' | b'a'..=b'f'));
    name.starts_with("seed-") || name.starts_with("retired-") || is_hex_hash
}

/// Performs the entire chain database conversion in one redb write transaction, publishing
/// `version[()] = 1` last.
fn chain(
    directory: &Path,
    cache_bytes: u64,
    writes: &metrics::Writes,
    source: &CheckedSource,
) -> Result<u64, StoreError> {
    let main = store::database(directory);
    let db = store::existing(main, &store::builder(cache_bytes), writes.clone())?;
    let write = db.begin_write()?;

    if source.pending == TablePresence::Present {
        retire_pending_ownership(&write, &source.chain)?;
        let _ = write.delete_table(RAW_PENDING_V11)?;
    }
    if source.executed == TablePresence::Present {
        let _ = write.delete_table(EXECUTED_V11)?;
    }

    let removed_files = retire_old_indexes(&write, store::RAW_FILES)?;
    let removed_replays = retire_old_indexes(&write, store::RAW_REPLAY_FILES)?;
    let indexes_removed = removed_files + removed_replays;
    if indexes_removed > 0 {
        store::catalogue_changed(&mut write.open_table(store::CATALOGUE_REVISION)?)?;
    }

    {
        let mut metadata = write.open_table(store::METADATA)?;
        for key in RETIRED_METADATA {
            let _ = metadata.remove(key)?;
        }
        let _ = metadata.insert(store::UNFILLED, 0)?;
    }

    let _ = write.open_table(store::PRUNING)?.insert(0, source.pruning.encode().as_slice())?;

    write.rename_table(CODE_V11, code::history::IDENTITIES)?;
    write
        .rename_table(HEAPPAGES_V11, <code::history::HeapPages as code::history::Family>::TABLE)?;
    write.rename_table(ETHEREUM_V11, ethereum::OCCURRENCES)?;
    write.rename_table(RUNTIMES_V11, runtime::PREPARED)?;
    write.rename_table(DURATIONS_V11, runtime::DURATIONS)?;
    write.rename_table(DECLARATIONS_V11, code::declared::DECLARATIONS)?;

    let _ = write.open_table(store::VERSION)?.insert((), format::STORE)?;

    sync::commit(write, writes)?;
    drop(db);
    Ok(indexes_removed)
}

/// Before dropping `pending`, removes any `code/1` or `heappages/1` identities supported solely
/// by pending sources (keeping any covered by surviving `files`), and if a code identity leaves,
/// drops sole-pending prepared rows and refolds `declarations/1` from surviving prepared facts.
fn retire_pending_ownership(
    write: &WriteTransaction,
    persisted: &Persisted,
) -> Result<(), StoreError> {
    let pending_sources = collect_family_sources(write, RAW_PENDING_V11)?;
    if pending_sources.code.is_empty() && pending_sources.heappages.is_empty() {
        return Ok(());
    }
    let kept_sources = collect_family_sources(write, store::RAW_FILES)?;

    if !pending_sources.heappages.is_empty() {
        let mut table = write.open_table(HEAPPAGES_V11)?;
        let _ = prune_family(&mut table, &kept_sources.heappages, &pending_sources.heappages)?;
    }
    if !pending_sources.code.is_empty() {
        prune_code_family(write, persisted, &kept_sources.code, &pending_sources.code)?;
    }
    Ok(())
}

fn prune_code_family(
    write: &WriteTransaction,
    persisted: &Persisted,
    kept: &FamilySources,
    pending: &FamilySources,
) -> Result<(), StoreError> {
    let removed_hashes = {
        let mut table = write.open_table(CODE_V11)?;
        prune_family(&mut table, kept, pending)?
    };
    if removed_hashes.is_empty() {
        return Ok(());
    }
    let mut surviving = Vec::new();
    let mut live_hashes: BTreeSet<[u8; code::HASH_BYTES]> =
        persisted.substitutes().iter().map(|&(_, _, hash)| hash).collect();
    for row in write.open_table(CODE_V11)?.iter()? {
        let (block, identity) = row?;
        if let Some(hash) = identity.value() {
            let _ = live_hashes.insert(hash);
        }
        surviving.push((block.value(), identity.value().map(sp_core::H256::from)));
    }
    let drop_hashes: BTreeSet<[u8; code::HASH_BYTES]> =
        removed_hashes.into_iter().flatten().filter(|hash| !live_hashes.contains(hash)).collect();
    if !drop_hashes.is_empty() {
        write.open_table(RUNTIMES_V11)?.retain(|hash, _| !drop_hashes.contains(&hash))?;
        write.open_table(DURATIONS_V11)?.retain(|hash, _| !drop_hashes.contains(&hash))?;
    }
    code::declared::fold_prepared(
        write,
        &surviving,
        RUNTIMES_V11,
        DECLARATIONS_V11,
        persisted.substitutes(),
    )
}

#[derive(Default)]
struct FamilySources {
    changes: Vec<RangeInclusive<u32>>,
    snapshots: BTreeSet<u32>,
}

impl FamilySources {
    fn is_empty(&self) -> bool {
        self.changes.is_empty() && self.snapshots.is_empty()
    }

    fn covers(&self, block: u32) -> bool {
        self.snapshots.contains(&block) || self.changes.iter().any(|range| range.contains(&block))
    }
}

#[derive(Default)]
struct CollectedSources {
    code: FamilySources,
    heappages: FamilySources,
}

fn collect_family_sources(
    write: &WriteTransaction,
    table: TableDefinition<'_, (Stored<Kind>, u32), store::RawRecord>,
) -> Result<CollectedSources, StoreError> {
    let code_entry = Entry::Main(Entry::of(well_known_keys::CODE).into_owned());
    let heap_entry = Entry::Main(Entry::of(well_known_keys::HEAP_PAGES).into_owned());
    let mut collected = CollectedSources::default();
    for row in write.open_table(table)?.iter()? {
        let (key, record) = row?;
        let (kind, revision) = source_catalogue_kind(key.value().0)?;
        if revision.is_some() {
            continue;
        }
        let Kind::Storage(storage) = kind else { continue };
        let (target, is_changes) = match &storage {
            Storage::Changes(entry) if *entry == code_entry => (&mut collected.code, true),
            Storage::Snapshot(entry) if *entry == code_entry => (&mut collected.code, false),
            Storage::Changes(entry) if *entry == heap_entry => (&mut collected.heappages, true),
            Storage::Snapshot(entry) if *entry == heap_entry => (&mut collected.heappages, false),
            Storage::Changes(_) | Storage::Snapshot(_) => continue,
        };
        let parsed = store::catalogue_record(record.value())?;
        let domain = file::domain(&Kind::Storage(storage), &parsed.range);
        if is_changes {
            target.changes.push(domain.first..=domain.last);
        } else {
            let _ = target.snapshots.insert(domain.first);
        }
    }
    Ok(collected)
}

fn prune_family<V>(
    table: &mut redb::Table<'_, u32, V>,
    kept: &FamilySources,
    pending: &FamilySources,
) -> Result<Vec<V>, StoreError>
where
    for<'value> V: Copy + 'static + redb::Value<SelfType<'value> = V>,
{
    let mut removed = Vec::new();
    for row in table.extract_if(|block, _| pending.covers(block) && !kept.covers(block))? {
        let (_, value) = row?;
        removed.push(value.value());
    }
    Ok(removed)
}

/// Extracts and removes every old Index row (revisions 1 and 2) from `table`, returning the count
/// removed.
fn retire_old_indexes<V: redb::Value + 'static>(
    write: &WriteTransaction,
    table: TableDefinition<'_, (Stored<Kind>, u32), V>,
) -> Result<u64, StoreError> {
    let mut table = write.open_table(table)?;
    let mut refusal = None;
    let mut removed: u64 = 0;
    for row in table.extract_if(|(encoded, _), _| match source_catalogue_kind(encoded) {
        Ok((_, Some(_))) => true,
        Ok((_, None)) => false,
        Err(failure) => {
            refusal = Some(failure);
            false
        }
    })? {
        let _ = row?;
        removed += 1;
    }
    match refusal {
        Some(failure) => Err(failure),
        None => Ok(removed),
    }
}

/// Decodes a version-11 catalogue kind raw, accepting legacy Index revision 1 and version-11
/// revision 2 (validating revision 2's identity) and refusing every unknown revision or tag.
fn source_catalogue_kind(encoded: &[u8]) -> Result<(Kind, Option<u8>), StoreError> {
    let mut input = encoded;
    if matches!(input.first(), Some(0 | 1)) {
        let storage = Storage::decode(&mut input)?;
        let (Storage::Changes(entry) | Storage::Snapshot(entry)) = &storage;
        if matches!(entry, Entry::Index(_)) {
            let revision = u8::decode_all(&mut input)?;
            match revision {
                SOURCE_LEGACY_INDEX => {}
                SOURCE_INDEX => {
                    let _ = identity::decode(entry)?;
                }
                _ => {
                    return Err(StoreError::UnsupportedArtifactVersion {
                        artifact: VersionedArtifact::IndexKind,
                        found: Some(u32::from(revision)),
                        expected: u32::from(SOURCE_INDEX),
                    });
                }
            }
            return Ok((Kind::Storage(storage), Some(revision)));
        }
    }
    Ok((Kind::decode_all(&mut &*encoded)?, None))
}
