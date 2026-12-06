//! Test access to store captures, counters and fixtures.

use core::ops::{Bound, ControlFlow, RangeInclusive};
use core::sync::atomic::Ordering;
use core::{fmt, slice};
use std::collections::BTreeSet;
use std::sync::Arc;

use parity_scale_codec::Encode as _;
use parking_lot::RwLock;
use redb::{ReadOnlyTable, ReadableDatabase as _, ReadableTable as _};
use shukuzo_core::block::Header;
use shukuzo_core::merkle::Entry;
use sp_core::H256;
use sp_core::traits::CallContext;

use crate::file::{Kind, Record};
use crate::finality::Finalized;
pub use crate::pin::testing::Reader;
use crate::store::{
    Catalogue, Committed, Core, FILES, FIRST_KEPT, METADATA, Published, Site, Store,
};
use crate::{StoreError, availability, close, code, file, finality, import, pin, runtime};

/// A call's capture of the store, as `Store::capture` takes it.
pub struct Snapshot {
    published: Arc<Committed>,
    _core: Arc<Core>,
}

/// A kept file as a peer lists it: its kind, its first block and its identity.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct KeptFile {
    /// The kind of file.
    pub kind: Kind,
    /// The first block the file serves.
    pub from: u32,
    /// The file's identity.
    pub file: file::File,
}

/// A file of a capture's catalogue with its native record.
#[derive(Debug, Clone, Copy, PartialEq, Eq, parity_scale_codec::Encode)]
pub struct RecordEntry<'capture> {
    /// The kind of file.
    pub kind: &'capture Kind,
    /// The first block the file serves.
    pub from: u32,
    /// The file's native record.
    pub record: &'capture Record,
}

impl fmt::Debug for Snapshot {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Snapshot").finish_non_exhaustive()
    }
}

/// Iterator over the native records of a [`Snapshot`], returned by [`Snapshot::records`].
pub struct SnapshotRecords<'captured> {
    /// Catalogue rows not yet returned.
    rows: <&'captured Catalogue as IntoIterator>::IntoIter,
}

impl fmt::Debug for SnapshotRecords<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SnapshotRecords").finish_non_exhaustive()
    }
}

impl<'captured> Iterator for SnapshotRecords<'captured> {
    type Item = RecordEntry<'captured>;

    fn next(&mut self) -> Option<Self::Item> {
        let ((kind, from), record) = self.rows.next()?;
        Some(RecordEntry { kind, from: *from, record: record.record() })
    }
}

impl Snapshot {
    /// The exact file catalogue held by this test capture, including pruning prerequisites: each
    /// file's native identity and range, without serving limits.
    pub fn records(&self) -> SnapshotRecords<'_> {
        SnapshotRecords { rows: self.published.published.catalogue.iter() }
    }

    /// The revision of the publication this capture holds.
    pub fn revision(&self) -> u64 {
        self.published.published.revision
    }
}

#[expect(
    clippy::multiple_inherent_impl,
    reason = "the test-only publication constructor lives with the fixtures that use it"
)]
impl Core {
    /// Restores the current files and metadata around a publication built by a fixture.
    pub(crate) fn opened(&self, mut published: Published) -> Result<Committed, StoreError> {
        let commit = self.identifier()?;
        let read = self.db.begin_read()?;
        self.restore_facts(&mut published, &read)?;
        self.publication(published, commit, read)
    }
}

/// Runs `fault` once on the closing pool after the next pass takes the closing slot.
pub fn before_close<Fault: FnOnce() + Send + 'static>(store: &Store, fault: Fault) {
    store.inject(Site::Close, fault);
}

/// Fails the next state iteration's read.
pub fn fail_state_iteration(store: &Store) {
    store.inject(Site::Read, || {});
}

/// Records an ancestry response from the store's current lowest block.
pub fn record_ancestry(
    store: &Arc<Store>,
    blocks: Vec<(Header, Vec<Vec<u8>>)>,
) -> Result<Header, StoreError> {
    let floor = match blocks.last() {
        Some((header, _)) => header.number,
        None => u32::MAX,
    };
    let mut ancestry = store.ancestry(floor)?;
    ancestry.push(blocks)?;
    ancestry.record()
}

/// Whether a block file holds the authenticated headers of `blocks`. Once the range lies
/// behind local closing, its raw bodies close without state files and its settled rows retire.
pub fn close_gap_blocks(store: &Store, blocks: RangeInclusive<u32>) -> Result<bool, StoreError> {
    let _backfill_guard = store.timer(|metrics| &metrics.backfill);
    let closing = store.closing.lock();
    if !close::gap::blocks(store, blocks.clone())? {
        return Ok(false);
    }
    let ready = {
        let read = store.core.db.begin_read()?;
        close::start(&read, store.chain.blocks_per_file())?
            .is_some_and(|start| *blocks.end() <= start.flat())
    };
    if ready {
        close::gap::bodies(store, blocks)?;
    }
    drop(closing);
    store.progress.notify();
    Ok(true)
}

/// The required-finality frontier from the first configured hard fork. Ancestry below that
/// floor authenticates history but derives no earlier authority set.
pub fn finality_validated(store: &Store) -> Result<Option<u32>, StoreError> {
    let _files_guard = store.core.files.read();
    let published = store.core.published.load_full();
    let floor = published.published.window(store).start;
    let (result, sets) = store.finality_result_from(&published, floor)?;
    if let Some(sets) = sets {
        store.sets.store(Some(sets));
    }
    Ok(result)
}

/// Whether unpruned history keeps every state and transition from genesis.
pub fn archive_history_complete(store: &Store) -> Result<bool, StoreError> {
    if store.pruning().states.is_some() {
        return Ok(false);
    }
    let _files_guard = store.core.files.read();
    let published = store.core.published.load_full();
    if published.published.complete != Some(0) || published.published.unvalidated.is_some() {
        return Ok(false);
    }
    let Some((head, _)) = published.published.finalized else { return Ok(false) };
    if head == 0 {
        return Ok(true);
    }
    match availability::transitions(&published, &(1..=head), &|| false)? {
        ControlFlow::Continue(complete) => Ok(complete),
        // reason: the predicate above is always false, so the coverage is never cancelled.
        ControlFlow::Break(()) => unreachable!("uncancelled transition coverage"),
    }
}

#[expect(
    clippy::multiple_inherent_impl,
    reason = "the methods shared by tests live beside their support types"
)]
impl Store {
    /// Observes root calls on this thread; production compiles no hook.
    pub fn observe_roots(observer: Option<fn(&'static str, bool)>) {
        crate::nodes::update::OBSERVER.set(observer);
    }

    /// Whether the live preparation still owns the import lock, observed by overlap tests.
    pub fn preparation_locked(&self) -> bool {
        self.core.preparing.is_locked()
    }

    /// Active preparation scopes on this store, including a scope which has taken its output.
    pub fn active_preparations(&self) -> usize {
        // reason: the count is a statistic; no other memory is published through it.
        self.core.active_preparations.iter().map(|count| count.load(Ordering::Relaxed)).sum()
    }

    /// Composite main/child checked SDK updates on this store.
    pub fn root_updates(&self) -> u64 {
        // reason: the count is a statistic; no other memory is published through it.
        self.core.root_updates.iter().map(|count| count.load(Ordering::Relaxed)).sum()
    }

    /// The lookups of `runtimes/2` this store made.
    pub fn runtime_lookups(&self) -> usize {
        // reason: the count is a statistic; no other memory is published through it.
        self.core.runtime_lookups.iter().map(|count| count.load(Ordering::Relaxed)).sum()
    }

    /// Checked results still owned by the importer, observed by failure and cancellation tests.
    pub fn root_results_held(&self) -> usize {
        // reason: the count is a statistic; no other memory is published through it.
        self.core
            .prepared_root_results
            .iter()
            .map(|count| count.load(Ordering::Relaxed))
            .sum::<usize>()
            + usize::from(self.core.prepared.lock().is_some())
    }

    /// The runtime of `:code` bytes `blob`, derived once per code hash.
    pub fn runtime(&self, blob: &[u8]) -> Result<Arc<runtime::Code>, StoreError> {
        self.runtimes.code(&code::history::hash(blob).0, || Ok(blob))
    }

    /// Selects the runtime at this kept header, even after the store advances.
    pub fn code_at(
        &self,
        head: &Finalized,
        context: CallContext,
    ) -> Result<code::Selection, StoreError> {
        code::point(self, head, context)
    }

    /// Verifies decoded fragments and folds them for a state import.
    pub fn warp(&self, fragments: &[finality::WarpSyncFragment]) -> Result<(), StoreError> {
        self.warp_with(
            fragments
                .iter()
                .map(|fragment| Ok((fragment.header.clone(), fragment.justification.encode()))),
            |authorities, header, proof| authorities.advance(slice::from_ref(header), Some(proof)),
        )
    }

    /// The kind, first block and identity a peer lists for encoded file `bytes`.
    pub fn claim(&self, bytes: &[u8]) -> KeptFile {
        let mut input = tempfile::tempfile().expect("the temporary directory allows a file");
        std::io::Write::write_all(&mut input, bytes)
            .expect("the temporary file takes the input bytes");
        let file = file::File::import(&mut &*bytes).expect("the claimed bytes decode as a file");
        let budget = Arc::new(
            shukuzo_core::memory::Budget::new(bytes.len() + 4 * file::READ_BYTES)
                .expect("the input fits the resource limit"),
        );
        let mut charge = budget.charge(0).expect("a zero charge fits the budget");
        let (_, (kind, range, _)) = file::testing::native(
            input,
            &file,
            &self.chain().genesis().hash(),
            &mut charge,
            self.chain.blocks_per_file(),
        )
        .expect("the claimed bytes declare a native file");
        KeptFile { kind, from: *range.blocks().start(), file }
    }

    /// Arms `fault` to run once at the next pass through `site`, as a panic or a pause there.
    pub(crate) fn inject<Fault: FnOnce() + Send + 'static>(&self, site: Site, fault: Fault) {
        if let Some(faults) = self.core.faults.first() {
            let _ = faults.lock().insert(site, Box::new(fault));
        }
    }

    /// Closes every committed snapshot or complete file range awaiting closing, pruning after
    /// each. Closing takes no import lock, so commits and readers continue through its file I/O.
    pub fn close_all(self: &Arc<Self>) -> Result<(), StoreError> {
        self.close_each(|| (), |(), _| {})
    }

    /// Whether a recorded block file covers `blocks`. This reads the catalogue without waiting
    /// for closing; the publisher still authenticates and records the actual range.
    pub fn has_block_file(&self, blocks: RangeInclusive<u32>) -> Result<bool, StoreError> {
        close::holds(
            &self.core.db.begin_read()?.open_table(FILES)?,
            &Kind::Chain(file::Chain::Block),
            &file::Range::Changes(blocks),
        )
    }

    /// The read transaction and publication each call captures as it begins, held until the
    /// returned capture drops, as a call suspended mid-read holds them.
    #[expect(
        clippy::unnecessary_wraps,
        reason = "the tests of several crates take the capture with `?` beside every other store read, and no caller needs a second form"
    )]
    pub fn capture(&self) -> Result<Snapshot, StoreError> {
        Ok(Snapshot { published: self.core.published.load_full(), _core: Arc::clone(&self.core) })
    }

    /// Drops the checked footer, binding and region descriptors this process keeps for `file`,
    /// as a store opened again starts without them, so its next open checks the file again.
    #[cfg(feature = "testing")]
    pub fn uncheck_test(&self, file: &file::File) {
        self.core.checked.lock().remove(&file.hash());
    }

    /// Records `block` as the first block whose files a removal kept, in the metadata row a
    /// removal writes, and installs the publication carrying it; no file is removed.
    pub fn record_first_kept_test(&self, block: u32) -> Result<(), StoreError> {
        let write = self.core.db.begin_write()?;
        let _ = write.open_table(METADATA)?.insert(FIRST_KEPT, block)?;
        write.commit()?;
        let published = self.core.facts();
        self.core.install(self.core.opened(published)?);
        Ok(())
    }

    /// The current publication's appended count, which selects the proofs its reads return.
    pub fn appended(&self) -> u64 {
        u64::from(self.core.published.load().published.appended)
    }

    /// The pin registry's entries.
    pub fn footprint(&self) -> usize {
        self.core.pins.lock().len()
    }

    /// The identity registry, which minting an identity takes; tests park minting by holding it.
    #[cfg(feature = "testing")]
    pub fn identities(&self) -> parking_lot::MutexGuard<'_, super::Pins> {
        self.core.pins.lock()
    }

    /// The SDK `state_at` calls this store has received for block `hash`.
    pub fn states(&self, hash: &H256) -> usize {
        self.states.iter().map(|states| states.lock().get(hash).copied().unwrap_or(0)).sum()
    }

    /// The identity clones this store's holders have made; a read borrows and makes none.
    pub fn identity_clones(&self) -> usize {
        // reason: the count is a statistic; no other memory is published through it.
        self.core.identity_clones.iter().map(|count| count.load(Ordering::Relaxed)).sum()
    }

    /// The files lock, which a reader holds from its snapshot through counting its pins; tests
    /// park a reader's work by holding it.
    pub fn files_lock(&self) -> &RwLock<()> {
        &self.core.files
    }

    /// The blocks the next closing would close; tests observe pending closing with it.
    pub fn boundary(&self) -> Result<Option<RangeInclusive<u32>>, StoreError> {
        Ok(close::boundary(&self.core.db.begin_read()?, self.chain.blocks_per_file())?
            .map(|range| range.blocks()))
    }

    /// Opens the kept file of `kind` starting at `from` and checks it.
    pub fn pin(self: &Arc<Self>, kind: &Kind, from: u32) -> Result<pin::Pin<'static>, StoreError> {
        let held = {
            let _files_guard = self.core.files.read();
            pin::open(self, kind, from)?
        };
        held.validate_file()?;
        Ok(held)
    }

    /// Pins the certified changes region beginning at `from` for a logical occurrence.
    pub fn pin_lookup_changes(
        self: &Arc<Self>,
        entry: &Entry,
        occurrence: import::Occurrence,
        from: u32,
    ) -> Result<pin::Pin<'static>, StoreError> {
        let physical = self.core.interpretation.entry(occurrence, entry)?;
        self.pin(&Kind::Storage(file::Storage::Changes(physical)), from)
    }

    /// Computes available history over files kept against closing and pruning.
    pub fn availability(
        self: &Arc<Self>,
        blocks: RangeInclusive<u32>,
    ) -> Result<availability::Rows, StoreError> {
        availability::nonempty(&blocks)?;
        let published = {
            let _files_guard = self.core.files.read();
            self.core.published.load_full()
        };
        let mut charge = import::charge(None, 0)?;
        let (firsts, _) = availability::selection::files(
            &published.file_catalogue(crate::store::FileAccess::Physical),
            None,
            *blocks.start(),
            *blocks.end(),
            &mut charge,
        )?;
        let origin = close::start_at(
            &published.read,
            published.published.finalized.map(|(number, _)| number),
            published.metadata()?,
            self.chain().blocks_per_file(),
        )?;
        let mut rows = availability::selection::project(
            self.core(),
            &published,
            &blocks,
            availability::Request {
                requested: &BTreeSet::new(),
                report: availability::Report::All,
            },
            &firsts,
            origin,
            None,
        )?;
        availability::states(self, &published.published, &mut rows, *blocks.end())?;
        Ok(rows)
    }

    /// The kept files of `entries` (all when `None`) holding blocks of `from..to`, each with its
    /// kind and starting block: segments, derived files and block files are left out, and so is a
    /// file whose identity a read found damaged.
    pub fn files(
        &self,
        entries: Option<&[Entry]>,
        from: u32,
        to: u32,
    ) -> Result<Vec<KeptFile>, StoreError> {
        let read = self.core.db.begin_read()?;
        let table = read.open_table(FILES)?;
        // reason: no file crosses a file boundary, so a row ending at or after `from` starts at or
        // after its file range; each kind is read as one key range.
        let low = from - from % self.chain().blocks_per_file();
        let mut files = Vec::new();
        let mut next = table.first()?.map(|(key, _)| key.value().0);
        while let Some(kind) = next {
            let wanted = match &kind {
                Kind::Storage(file::Storage::Changes(entry) | file::Storage::Snapshot(entry)) => {
                    kind.derived().is_none()
                        && entries.is_none_or(|entries| entries.contains(entry))
                }
                Kind::Chain(file::Chain::Merkle) => true,
                Kind::Chain(file::Chain::Block) => false,
            };
            if wanted {
                self.push_listed(&table, &kind, low, from, to, &mut files)?;
            }
            next = table
                .range((Bound::Excluded((kind, u32::MAX)), Bound::Unbounded))?
                .next()
                .transpose()?
                .map(|(key, _)| key.value().0);
        }
        Ok(files)
    }

    /// Appends to `files` the files of `kind` that `files` lists, read from `table` between the
    /// key `low` and the block `to`.
    fn push_listed(
        &self,
        table: &ReadOnlyTable<(Kind, u32), Record>,
        kind: &Kind,
        low: u32,
        from: u32,
        to: u32,
        files: &mut Vec<KeptFile>,
    ) -> Result<(), StoreError> {
        for row in table.range((kind.clone(), low)..=(kind.clone(), to))? {
            let (position, row) = row?;
            let (listed, start) = position.value();
            let Record { file, range, crc: _, writes: _ } = row.value();
            let (first, last) = (*range.blocks().start(), *range.blocks().end());
            let outside = last < from || first >= to;
            if outside || matches!(range, file::Range::Segment(_)) {
                continue;
            }
            let damaged = self
                .core
                .checked
                .lock()
                .rows()
                .get(&file.hash())
                .is_some_and(|seen| seen.damaged());
            if !damaged {
                files.push(KeptFile { kind: listed, from: start, file });
            }
        }
        Ok(())
    }
}
