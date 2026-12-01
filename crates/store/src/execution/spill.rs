use core::ops::Bound;
use std::collections::BTreeMap;
use std::path::Path;
use std::sync::Arc;

use parity_scale_codec::{Decode, DecodeAll as _, Encode};
use redb::TableDefinition;
use shukuzo_core::merkle::{Entry, MerkleValues};
use sp_blockchain::HeaderBackend as _;
use sp_core::H256;
use sp_core::traits::CallContext;
use sp_runtime::traits::BlakeTwo256;
use sp_state_machine::{Backend as _, StorageChanges, StorageCollection};
use sp_storage::StateVersion;
use sp_storage::well_known_keys::{CODE, HEAP_PAGES};

use crate::execution::{Backend, Start, trie};
use crate::unfinalized::MerkleDelta;
use crate::{Store, StoreError};

/// Spill pins keep this directory alive without entering kept-file retirement.
pub(crate) struct Spill {
    directory: tempfile::TempDir,
}

impl Spill {
    pub(crate) fn new(directory: &Path, parent: u32) -> Result<Arc<Self>, StoreError> {
        std::fs::create_dir_all(directory).map_err(StoreError::Create)?;
        Ok(Arc::new(Self {
            directory: tempfile::Builder::new()
                .prefix(&format!("{parent}-"))
                .tempdir_in(directory)
                .map_err(StoreError::Create)?,
        }))
    }

    pub(crate) fn path(&self) -> &Path {
        self.directory.path()
    }
}

type Positions = TableDefinition<'static, ((&'static [u8], &'static [u8]), u32), &'static [u8]>;
pub(crate) const POSITIONS: Positions = TableDefinition::new("spill_positions");
type PositionTable<'write> =
    redb::Table<'write, ((&'static [u8], &'static [u8]), u32), &'static [u8]>;
type ReadPositions = redb::ReadOnlyTable<((&'static [u8], &'static [u8]), u32), &'static [u8]>;

#[derive(Decode, Encode)]
struct Position {
    first: u32,
    last: u32,
    page: u32,
    run: u32,
    array: Option<Array>,
}

#[derive(Decode, Encode)]
struct Array {
    segment: u32,
    slot: u32,
    first: u8,
    last: u8,
    full: bool,
}

/// The current range's spilled places, in key and segment order.
pub(crate) struct SpillKeys {
    table: ReadPositions,
    _db: Arc<redb::Database>,
    _store: Arc<Store>,
}

impl SpillKeys {
    pub(crate) fn new(table: ReadPositions, db: Arc<redb::Database>, store: Arc<Store>) -> Self {
        Self { table, _db: db, _store: store }
    }

    pub(crate) fn each(
        &self,
        entry: &Entry,
        mut place: impl FnMut(&[u8], &crate::state::index::KeyLocation) -> Result<bool, StoreError>,
    ) -> Result<(), StoreError> {
        let entry = entry.encode();
        let start = ((entry.as_slice(), &[][..]), 0);
        for row in self.table.range((Bound::Included(start), Bound::Unbounded))? {
            let (key, position) = row?;
            let ((region, key), segment) = key.value();
            if region != entry.as_slice() {
                break;
            }
            let Ok(Position { first, last, page, run, array }) =
                Position::decode_all(&mut position.value())
            else {
                return Err(StoreError::MalformedScratch);
            };
            let location = crate::state::index::KeyLocation {
                segment,
                first,
                last,
                at: crate::file::raw::paged::At { page, run },
                array: array.map(|Array { segment: group, slot, first: from, last: to, full }| {
                    crate::file::raw::paged::Place {
                        segment: group,
                        slot,
                        first: from,
                        last: to,
                        full,
                    }
                }),
            };
            if !place(key, &location)? {
                break;
            }
        }
        Ok(())
    }
}

/// Reads the immutable Keys page of each output. The range merge keeps only its current place.
pub(crate) fn index(
    table: &mut PositionTable<'_>,
    pin: &crate::pin::Pin<'_>,
    entry: &Entry,
) -> Result<(), StoreError> {
    let region = entry.encode();
    let segment = *pin.declared_range().blocks().start();
    let mut pages = pin.raw(pin.read_bytes()?)?;
    let mut runs = pages.runs(&Bound::Unbounded);
    let mut encoded = Vec::new();
    while let Some(run) = runs.next()? {
        let at = run.at();
        let (mut arrays, inline) = run.places();
        let (first, last, array) = match (arrays.next(), inline) {
            (Some((place, first, last)), None) if arrays.next().is_none() => (
                first,
                last,
                Some(Array {
                    segment: place.segment,
                    slot: place.slot,
                    first: place.first,
                    last: place.last,
                    full: place.full,
                }),
            ),
            (None, Some((first, last))) => (first, last, None),
            _ => return Err(StoreError::RecordMismatch),
        };
        encoded.clear();
        Position { first, last, page: at.page, run: at.run, array }.encode_to(&mut encoded);
        let _ = table.insert(((region.as_slice(), run.key()), segment), encoded.as_slice())?;
    }
    Ok(())
}

/// What a run takes from its backend's start.
struct Beginning {
    parent: u32,
    inventory: trie::Inventory,
    starting: u32,
    directory: std::path::PathBuf,
}

/// One serial execution's current range; only its spilled segments keep logical changes.
#[clippy::has_significant_drop]
#[expect(
    clippy::field_scoped_visibility_modifiers,
    reason = "close execution borrows several fields mutably at once (live, records, merkle), which accessor methods would forbid; the fields cannot be all `pub` because their types are crate-private"
)]
pub struct Run {
    pub(crate) store: Arc<Store>,
    pub(crate) backend: Arc<Backend>,
    pub(crate) spill: Arc<Spill>,
    pub(crate) parent: u32,
    pub(crate) merkle: MerkleValues,
    /// The executed blocks since the last spilled segment, and the Merkle values before them.
    interval: (Vec<Arc<crate::changes::Changes>>, MerkleValues),
    pub(crate) live: BTreeMap<Entry, u64>,
    pub(crate) records: BTreeMap<(crate::file::Kind, u32), crate::file::Record>,
    positions: Option<Arc<SpillKeys>>,
    code: BTreeMap<u32, Arc<crate::runtime::Code>>,
    // The `:heappages` from each state where it changes, under which the next block executed.
    heap_pages: BTreeMap<u32, Option<u64>>,
    pub(crate) starting: u32,
}

impl core::fmt::Debug for Run {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.debug_struct("Run")
            .field("parent", &self.parent)
            .field("starting", &self.starting)
            .finish_non_exhaustive()
    }
}

impl Run {
    /// The block the current range executes on top of.
    pub fn parent(&self) -> u32 {
        self.parent
    }
    /// The last block this run executed.
    pub fn number(&self) -> u32 {
        self.backend.blockchain.execution.read().number
    }

    /// Starts a run from the backend's execution start and opens its spill directory.
    pub fn new(backend: Arc<Backend>, _cache: usize) -> Result<Self, StoreError> {
        let store = Arc::clone(&backend.blockchain.store);
        let Beginning { parent, inventory: trie::Inventory { merkle, live }, starting, directory } = {
            let mut scratch = backend.scratch.lock();
            let state = backend.blockchain.execution.read();
            // reason: genesis, positioning and restore each construct a backend with its start,
            // and this run is its only taker.
            let start = backend.start.lock().take().expect("a run is the only taker of the start");
            let inventory = match start {
                Start::Positioned { seeding, inventory } => {
                    *scratch = Some(seeding.accept(&state)?);
                    inventory
                }
                Start::Restored(inventory) => inventory,
            };
            // reason: restore supplies the scratch; the other starts flushed it above.
            let scratch = scratch.as_ref().expect("the start leaves the scratch initialized");
            Beginning {
                parent: state.number,
                inventory,
                starting: scratch.starting(),
                directory: scratch.directory().join("spill"),
            }
        };
        let spill = Spill::new(&directory, parent)?;
        let interval = (Vec::new(), merkle.clone());
        let mut run = Self {
            store,
            backend,
            spill,
            parent,
            merkle,
            interval,
            live,
            records: BTreeMap::new(),
            positions: None,
            code: BTreeMap::new(),
            heap_pages: BTreeMap::new(),
            starting,
        };
        let _ = run.capture_code(parent)?;
        run.capture_heap_pages(parent)?;
        crate::close::execution(&run)?;
        Ok(run)
    }

    fn capture_code(&mut self, number: u32) -> Result<Arc<crate::runtime::Code>, StoreError> {
        let Some(index) = self.merkle.position(CODE) else {
            return Err(StoreError::MissingCodeEntry { block: number });
        };
        let value = self
            .merkle
            .elements()
            .get(index)
            .expect("a found position indexes its element")
            .value();
        let hash = if value.hashed {
            H256::from_slice(value.bytes)
        } else {
            crate::code::history::hash(value.bytes)
        };
        let state = self.backend.state_at_current();
        let code = self.store.runtimes().code(&hash.0, || {
            let Ok(stored) = state.storage(CODE) else { return Err(StoreError::ReadState) };
            let Some(code) = stored else {
                return Err(StoreError::MissingCodeEntry { block: number });
            };
            Ok(code)
        })?;
        let _ = self.code.insert(number, Arc::clone(&code));
        Ok(code)
    }

    fn capture_heap_pages(&mut self, number: u32) -> Result<(), StoreError> {
        let state = self.backend.state_at_current();
        let Ok(value) = state.storage(HEAP_PAGES) else { return Err(StoreError::ReadState) };
        let _ = self.heap_pages.insert(number, crate::code::heap_pages(value.as_deref()));
        Ok(())
    }

    /// The `:heappages` block `state + 1` executed under: this run's where it executed that
    /// block, and below its first state the code history's, as [`Self::codes`] reads code.
    #[expect(
        clippy::disallowed_methods,
        reason = "the range has no lower bound, so no bounds are out of order"
    )]
    pub(crate) fn heap_pages(&self, state: u32) -> Result<Option<u64>, StoreError> {
        match self.heap_pages.range(..=state).next_back() {
            Some((_, pages)) => Ok(*pages),
            None => {
                crate::code::history::heap_pages(&self.store.core().published.load().read, state)
            }
        }
    }

    /// The `:heappages` this run holds from each state where it changes, its first as captured.
    pub(crate) fn heap_pages_identities(&self) -> impl Iterator<Item = (u32, Option<u64>)> {
        self.heap_pages.iter().map(|(number, pages)| (*number, *pages))
    }

    pub(crate) fn identities(&self) -> impl Iterator<Item = (u32, H256)> {
        self.code.iter().map(|(number, code)| (*number, H256::from(code.hash())))
    }

    #[expect(
        clippy::disallowed_methods,
        reason = "the range has no lower bound, so no bounds are out of order"
    )]
    pub(crate) fn codes(
        &self,
        end: u32,
        call: CallContext,
    ) -> Result<Vec<crate::code::Run>, StoreError> {
        let mut runs: Vec<crate::code::Run> = Vec::new();
        let (from, end) = match call {
            CallContext::Offchain => (self.parent, end),
            CallContext::Onchain => {
                let Some(end) = end.checked_sub(1) else { return Ok(runs) };
                (self.parent.saturating_sub(1), end)
            }
        };
        // A received seed authenticates code only from its original state onward.
        let from = from.max(self.starting);
        // reason: Run construction captures its current code, and recording keeps a predecessor.
        let first = *self.code.first_key_value().expect("run construction captures current code").0;
        if from < first && from <= end {
            let (sources, mut charge) =
                crate::code::history::sources(&self.store, from..=end.min(first - 1), None, None)?;
            runs = crate::code::prepare(
                sources.iter().map(|(range, source)| (range.clone(), source.as_ref())),
                call,
                &mut charge,
            )?;
            let missing = runs.iter().find(|run| run.selection.is_none());
            if let Some(run) = missing {
                return Err(StoreError::MissingCode { block: *run.states.start() });
            }
        }
        for number in from.max(first)..=end {
            // reason: initialization captures the starting code and range recording keeps its predecessor.
            let (_, code) = self
                .code
                .range(..=number)
                .next_back()
                .expect("initialization captures the starting code");
            let Some(hash) = self.store.hash(number).map_err(StoreError::from)? else {
                return Err(StoreError::MissingHeader { block: number });
            };
            let selected = crate::code::Selection::new(
                self.store.chain(),
                self.store.runtimes(),
                &(number, hash),
                call,
                Arc::clone(code),
            );
            if let Some(crate::code::Run { states, selection: Some(previous) }) = runs.last_mut()
                && previous.code().hash() == selected.code().hash()
                && previous.substitute() == selected.substitute()
            {
                *states = *states.start()..=number;
            } else {
                runs.push(crate::code::Run { states: number..=number, selection: Some(selected) });
            }
        }
        Ok(runs)
    }

    /// The post-state root is checked before the trie, spill or range inventory advances. A block
    /// that ends a file range records the range's history.
    pub fn apply(
        &mut self,
        hash: &H256,
        changes: StorageChanges<BlakeTwo256>,
        prepared: crate::prepare::Prepared,
        auxiliary: Vec<(Vec<u8>, Option<Vec<u8>>)>,
        version: StateVersion,
    ) -> Result<(), StoreError> {
        drop(changes.transaction);
        let previous = self.backend.state_at_current();
        let computed = prepared.checked(
            previous.root(),
            &changes.main_storage_changes,
            &changes.child_storage_changes,
            version,
        )?;
        if computed.root != changes.transaction_storage_root {
            return Err(StoreError::from(sp_blockchain::Error::InvalidStateRoot));
        }
        let mut tallies = BTreeMap::<_, i64>::new();
        let computed = computed.canonicalized_with(
            version,
            &|node, position| previous.node(node, &position),
            |child, key, was, value| {
                let entry = match child {
                    Some(child) => Entry::Child(Box::<[u8]>::from(child)),
                    None => Entry::Main(Entry::of(key).into_owned()),
                };
                *tallies.entry(entry).or_insert(0) += i64::from(value.is_some()) - i64::from(was);
            },
        )?;
        // reason: the commit takes the execution trie's write lock, which this state reads under.
        drop(previous);
        self.backend.commit(hash, &computed.root, computed.transaction, auxiliary)?;
        let main = computed.main;
        let children = computed.children;
        self.adjust(tallies)?;
        let (number, delta) = self.rewritten(&main)?;
        self.merkle = crate::state::successor(&self.merkle, delta.clone())?;
        let changed_code = main.iter().any(|(key, _)| key.as_slice() == CODE);
        let changed_heap_pages = main.iter().any(|(key, _)| key.as_slice() == HEAP_PAGES);
        let logical = crate::changes::Changes::new(number, version, main, children, delta)?;
        self.interval.0.push(Arc::new(logical));
        if (number + 1).is_multiple_of(crate::store::SEGMENT_BLOCKS) {
            self.spill()?;
        }
        if changed_heap_pages {
            self.capture_heap_pages(number)?;
        }
        // reason: the run holds no state whose code this binary cannot prepare, as the store
        // holds none.
        if changed_code {
            self.capture_code(number)?.validate_execution(self.heap_pages(number)?)?;
        }
        // reason: a range's close reads the execution's state at the range's end, so the run
        // records each file range the block ends; no record then spans a range boundary.
        if self.store.chain().is_file_range_end(number) {
            self.record_history()?;
        }
        Ok(())
    }

    /// Applies each entry's change of live rows.
    fn adjust(&mut self, tallies: BTreeMap<Entry, i64>) -> Result<(), StoreError> {
        for (entry, change) in tallies {
            let count = self.live.entry(entry).or_insert(0);
            let Some(next) = count.checked_add_signed(change) else {
                return Err(StoreError::CountOverflow);
            };
            *count = next;
        }
        Ok(())
    }

    /// The entries `main` rewrites with their values in the execution trie, in key order, and
    /// the block the trie stands at.
    fn rewritten(&self, main: &StorageCollection) -> Result<(u32, MerkleDelta), StoreError> {
        let execution = self.backend.blockchain.execution.read();
        let keys: std::collections::BTreeSet<_> =
            main.iter().map(|(key, _)| Entry::of(key).into_owned()).collect();
        let mut delta = trie::read(
            |hash, prefix| execution.nodes.node(hash, &prefix),
            |db| {
                let mut delta = Vec::new();
                for entry in keys {
                    let value = trie::element(db, &execution.root, &entry)?;
                    delta.push((entry, value));
                }
                Ok(delta)
            },
        )?;
        let number = execution.number;
        delta.sort_unstable_by(|first, second| first.0.bytes().cmp(second.0.bytes()));
        Ok((number, delta))
    }

    /// Spills the blocks executed since the last segment as one unflushed segment pair, which a
    /// restart discards with the scratch.
    pub(crate) fn spill(&mut self) -> Result<(), StoreError> {
        let (blocks, parent) = &self.interval;
        if blocks.is_empty() {
            return Ok(());
        }
        let written = crate::close::segment::write(
            &self.store,
            self.spill.path(),
            crate::close::Flush::Unflushed,
            blocks,
            || Ok(parent.elements().iter().cloned().map(Ok)),
        )?;
        let records: Vec<_> = written.into_iter().map(crate::close::Written::into_record).collect();
        {
            let scratch = self.backend.scratch.lock();
            let Some(scratch) = scratch.as_ref() else { return Err(StoreError::MalformedScratch) };
            self.positions = Some(Arc::new(scratch.spill(&self.store, &self.spill, &records)?));
        }
        for (kind, record) in records {
            let _ = self.records.insert((kind, *record.range.blocks().start()), record);
        }
        self.interval = (Vec::new(), self.merkle.clone());
        Ok(())
    }

    /// This run's spilled `kind` segments intersecting `blocks`: the key index of their file
    /// range and their pins, the range merge's input as a publication supplies it for the store.
    pub(crate) fn segments(
        &self,
        kind: &crate::file::Kind,
        blocks: &core::ops::RangeInclusive<u32>,
    ) -> crate::close::merge::Segments<'static> {
        #[expect(
            clippy::disallowed_methods,
            reason = "the lower bound of the range has the same kind and a zero block, below its upper"
        )]
        let pins = self
            .records
            .range((kind.clone(), 0)..=(kind.clone(), u32::MAX))
            .filter(|(_, record)| {
                record.range.blocks().start() <= blocks.end()
                    && record.range.blocks().end() >= blocks.start()
            })
            .map(|((_, from), record)| {
                (
                    *from,
                    crate::pin::spilled(
                        self.store.core(),
                        &self.spill,
                        &self.store.chain().genesis_hash(),
                        kind,
                        record,
                    ),
                )
            })
            .collect();
        let index = crate::close::merge::SegmentIndex::Spilled(self.positions.clone());
        crate::close::merge::Segments { index, pins }
    }

    /// Closes the current range into the store's files, saves the scratch and starts the next.
    pub fn record(&mut self) -> Result<(), StoreError> {
        self.spill()?;
        crate::close::execution(self)?;
        self.save()?;
        self.recorded()
    }

    /// The completed span's upper neighbour owns this boundary's scratch. Keep our previous
    /// checkpoint until retirement; a kill before cleanup then leaves distinct saved ends.
    pub fn record_history(&mut self) -> Result<(), StoreError> {
        self.spill()?;
        crate::close::execution(self)?;
        self.recorded()
    }

    /// Also used before continuing a span extended after its terminal range was recorded.
    pub fn checkpoint(&self) -> Result<(), StoreError> {
        if self.number() != self.parent {
            return Err(StoreError::MissingHistory { block: self.number() });
        }
        self.save()
    }

    fn save(&self) -> Result<(), StoreError> {
        let scratch = self.backend.scratch.lock();
        let Some(scratch) = scratch.as_ref() else { return Err(StoreError::MalformedScratch) };
        let mut execution = self.backend.blockchain.execution.write();
        execution.nodes = scratch.record(&execution)?;
        Ok(())
    }

    fn recorded(&mut self) -> Result<(), StoreError> {
        let number = self.number();
        self.positions = None;
        {
            let scratch = self.backend.scratch.lock();
            let Some(scratch) = scratch.as_ref() else { return Err(StoreError::MalformedScratch) };
            scratch.clear_spill()?;
        }
        let files: BTreeMap<_, _> = core::mem::take(&mut self.records)
            .into_values()
            .map(|record| (record.file.hash(), record.file))
            .collect();
        for file in files.into_values() {
            std::fs::remove_file(self.spill.path().join(file.name()))
                .map_err(StoreError::Remove)?;
            self.store.core().readers.remove(&file.hash());
            self.store.core().checked.lock().remove(&file.hash());
        }
        *self.backend.lease.lock() = self.store.core().lease(number);
        self.parent = number;
        // The next range's parent is typed by the code that executed its last block, on the
        // instance of the heap pages that block executed under.
        if let Some(parent) = number.checked_sub(1) {
            in_force_from(&mut self.code, parent);
            in_force_from(&mut self.heap_pages, parent);
        }
        Ok(())
    }
}

/// Drops the changes before the one in force at `state`.
#[expect(
    clippy::disallowed_methods,
    reason = "the range has no lower bound, so no bounds are out of order"
)]
fn in_force_from<T>(changes: &mut BTreeMap<u32, T>, state: u32) {
    if let Some(&from) = changes.range(..=state).next_back().map(|(number, _)| number) {
        changes.retain(|number, _| *number >= from);
    }
}

impl Drop for Run {
    fn drop(&mut self) {
        for record in self.records.values() {
            self.store.core().readers.remove(&record.file.hash());
            self.store.core().checked.lock().remove(&record.file.hash());
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    impl Run {
        /// The physical node keys the next scratch checkpoint writes.
        pub(crate) fn checkpoint_keys(&self) -> std::collections::BTreeSet<Vec<u8>> {
            self.backend.blockchain.execution.read().nodes.checkpoint_keys()
        }

        /// Logical test stores prepare through the same scoped checked-root path.
        pub(crate) fn apply_raw(
            &mut self,
            hash: H256,
            changes: StorageChanges<BlakeTwo256>,
            auxiliary: Vec<(Vec<u8>, Option<Vec<u8>>)>,
            version: StateVersion,
        ) -> Result<(), StoreError> {
            let scope = self.backend.scope();
            let previous = self.backend.state_at_current();
            let children: Vec<_> = changes
                .child_storage_changes
                .iter()
                .map(|(child, rows)| (sp_storage::ChildInfo::new_default(child), rows))
                .collect();
            let _ = previous.full_storage_root(
                changes
                    .main_storage_changes
                    .iter()
                    .map(|(key, value)| (key.as_slice(), value.as_deref())),
                children.iter().map(|(child, rows)| {
                    (child, rows.iter().map(|(key, value)| (key.as_slice(), value.as_deref())))
                }),
                version,
            );
            let prepared = scope.finish(previous.root(), &changes, version)?;
            drop(previous);
            self.apply(&hash, changes, prepared, auxiliary, version)
        }
    }
}
