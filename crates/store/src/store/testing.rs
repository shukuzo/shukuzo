//! Test access to store captures, counters and fixtures.

use core::ops::{Bound, ControlFlow, RangeInclusive};
use core::{fmt, slice};
use std::collections::BTreeSet;
use std::sync::Arc;

use parity_scale_codec::Encode as _;
use parking_lot::RwLock;
use redb::{ReadOnlyTable, ReadableDatabase as _, ReadableTable as _};
use shukuzo_core::block::Header;
use shukuzo_core::merkle::Entry;
use sp_core::traits::CallContext;
use sp_storage::well_known_keys::DEFAULT_CHILD_STORAGE_KEY_PREFIX;

use crate::file::{Kind, Record};
use crate::finality::Finalized;
pub use crate::pin::testing::Reader;
use crate::store::{Catalogue, Committed, Core, FILES, FIRST_KEPT, METADATA, Published, Store};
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

/// Whether unpruned history keeps every state and transition from genesis.
pub fn archive_history_complete(store: &Store) -> Result<bool, StoreError> {
    if store.pruning().states.is_some() {
        return Ok(false);
    }
    let _files_guard = store.core.files.read();
    let published = store.core.published.load_full();
    if published.published.complete != Some(0) {
        return Ok(false);
    }
    let Some(head) = published.published.committed.map(|head| head.number()) else {
        return Ok(false);
    };
    if head == 0 {
        return Ok(true);
    }
    match availability::transitions(&published, &(1..=head), &|| false) {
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
    /// Whether the live preparation still owns the import lock, observed by overlap tests.
    pub fn preparation_locked(&self) -> bool {
        self.core.preparing.is_locked()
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
        let header = head.header();
        let at = match context {
            CallContext::Onchain if header.number > 0 => (header.number - 1, header.parent_hash),
            CallContext::Onchain | CallContext::Offchain => (header.number, head.hash()),
        };
        let capture = code::capture(self, head, at.0..=at.0, context, None)?.check(self)?;
        let Some((_, Some(source))) = capture.source(at.0) else {
            return Err(StoreError::MissingCode { block: at.0 });
        };
        source
            .prepare(context)?
            .filter(|selection| selection.at() == at)
            .ok_or(StoreError::MissingCode { block: at.0 })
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
        let physical = occurrence.entry(entry)?;
        self.pin(&Kind::Storage(file::Storage::Changes(physical)), from)
    }

    /// Computes available history of every entry over files kept against closing and pruning:
    /// each entry a file of `blocks` keeps, each entry the open state writes through `head`, and
    /// bodies.
    pub fn availability(
        self: &Arc<Self>,
        blocks: RangeInclusive<u32>,
        head: u32,
    ) -> Result<availability::Rows, StoreError> {
        availability::nonempty(&blocks)?;
        let published = {
            let _files_guard = self.core.files.read();
            self.core.published.load_full()
        };
        let mut names = BTreeSet::from([Entry::Extrinsics]);
        filed(&published.file_catalogue(crate::store::FileAccess::Physical), &blocks, &mut names)?;
        written(&published, &blocks, &mut names)?;
        let origin = close::start_at(
            &published.read,
            published.published.committed.as_ref(),
            published.metadata()?,
            self.chain().blocks_per_file(),
        )?;
        let mut rows = availability::selection::project(
            self.core(),
            &published,
            &blocks,
            published.published.states(head).as_slice(),
            &names,
            (head, origin),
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
                .is_some_and(pin::CheckedFile::damaged);
            if !damaged {
                files.push(KeptFile { kind: listed, from: start, file });
            }
        }
        Ok(())
    }
}

/// Adds each storage entry a file visible through the end of `blocks` keeps, and each index of
/// keys in its logical spelling.
fn filed(
    catalogue: &crate::store::FileCatalogue<'_>,
    blocks: &RangeInclusive<u32>,
    names: &mut BTreeSet<Entry>,
) -> Result<(), StoreError> {
    for kind in catalogue.candidates().kinds() {
        let Kind::Storage(file::Storage::Snapshot(entry) | file::Storage::Changes(entry)) = kind
        else {
            break;
        };
        if catalogue.first_visible(kind, ..=*blocks.end()).is_none() {
            continue;
        }
        let Entry::Index(_) = entry else {
            let _ = names.insert(entry.clone());
            continue;
        };
        let (occurrence, path) = import::index::identity::decode(entry)?;
        if occurrence == import::Occurrence::Keys {
            let _ = names.insert(Entry::Index(scale_info::Path { segments: Vec::from(path) }));
        }
    }
    Ok(())
}

/// Adds each entry the captured flat commitment and open writes through the end of `blocks`
/// hold.
fn written(
    published: &Committed,
    blocks: &RangeInclusive<u32>,
    names: &mut BTreeSet<Entry>,
) -> Result<(), StoreError> {
    if published.published.drained() > *blocks.end() {
        return Ok(());
    }
    // reason: an initial bootstrap reports its named storage as filed only after the
    // first snapshot publishes.
    let pending = crate::store::metadata_row(published.metadata()?, crate::store::SNAPSHOT)?;
    if pending.is_some() && pending == published.published.complete {
        return Ok(());
    }
    for element in published.published.drained_merkle.elements() {
        let _ = names.insert(Entry::Main(Entry::of(element.key()).into_owned()));
    }
    for changes in published.sources.iter().flat_map(|(_, _, source)| source.changes()) {
        if changes.number() > *blocks.end() {
            break;
        }
        for row in changes.merkle_rows() {
            let _ = names.insert(Entry::Main(Entry::of(row.key).into_owned()));
        }
        for (child, _) in changes.children() {
            let _ = names.insert(Entry::Child(Box::from(child)));
        }
        for (key, _) in changes.main().iter() {
            if let Some(child) = key.strip_prefix(DEFAULT_CHILD_STORAGE_KEY_PREFIX) {
                let _ = names.insert(Entry::Child(Box::from(child)));
            }
        }
    }
    Ok(())
}

/// Rewrites the chain row in `write` in the form a binary before chain database version 9 wrote,
/// whose inputs before version 8 held the index alias `groups` after the timestamp binding.
pub fn of_earlier_inputs(
    write: &redb::WriteTransaction,
    groups: &[BTreeSet<scale_info::Path<scale_info::form::PortableForm>>],
) {
    let mut table = write.open_table(crate::store::CHAIN).expect("the chain table opens");
    let kept = table
        .get(0)
        .expect("the chain row reads")
        .expect("a store keeps its chain row")
        .value()
        .to_vec();
    // reason: the row keeps the blocks of a file and the genesis hash before its inputs.
    let rest = &mut &kept[4 + 32..];
    let _ = <Vec<crate::chain::AuthoritySetHardFork> as parity_scale_codec::Decode>::decode(rest)
        .expect("the chain row holds this version's inputs");
    let at = kept.len() - rest.len();
    let mut earlier = kept[..at].to_vec();
    earlier.push(0);
    let metadata = write.open_table(METADATA).unwrap();
    if crate::store::metadata(&metadata, 0).unwrap() < crate::format::INPUTS {
        groups.encode_to(&mut earlier);
    }
    earlier.extend_from_slice(rest);
    earlier_runtimes(write);
    assert!(write.delete_table(runtime::DURATIONS).unwrap());
    let _ = table.insert(0, earlier.as_slice()).expect("the chain row writes");
}

/// The prepared codes before their structural outcomes were recorded.
pub(crate) fn earlier_runtimes(write: &redb::WriteTransaction) {
    {
        let prepared = write.open_table(runtime::PREPARED).unwrap();
        let mut previous = write.open_table(runtime::PREVIOUS).unwrap();
        for row in prepared.iter().unwrap() {
            let (hash, value) = row.unwrap();
            let mut bytes = value.value();
            let (version, choice) =
                runtime::head::<code::declared::Resolution, _>(&mut bytes).unwrap();
            let mut encoded = (version, choice.and_then(Result::ok).map(|_| ())).encode();
            encoded.extend_from_slice(bytes);
            let _ = previous.insert(hash.value(), encoded.as_slice()).unwrap();
        }
    }
    let _ = write.delete_table(runtime::PREPARED).unwrap();
}
