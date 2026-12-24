use core::cmp::Ordering;
use core::ops::{Bound, ControlFlow, RangeInclusive};
use core::{fmt, mem};
use std::collections::BTreeMap;
use std::sync::Arc;

use either::Either;
use parity_scale_codec::{Decode, Encode};
use shukuzo_core::merkle::{Entry, StorageBytes};
use sp_core::H256;

use crate::StoreError;
pub(crate) use crate::availability::Provenance;
use crate::file::raw::StorageRow;
use crate::file::{self, Kind, Storage};
use crate::import::cursor::FileReads;
use crate::import::history::merge::{self, Heap};
use crate::state::held::{Branch, Cursor, Place, Trie};
use crate::state::kept::HistoryAnchor;
use crate::store::{Committed, Core, Published};

pub(crate) const NATIVE_TUPLE_LENGTH_BYTES: usize = 2 * 5;

/// The most one batch holds: its rows and their bytes.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Limit {
    /// The rows of one batch.
    pub rows: usize,
    /// The bytes of one batch's rows.
    pub bytes: usize,
}

/// The source chosen from one immutable publication. The snapshot number identifies
/// its exact file, never a new search for a predecessor.
#[derive(Clone, Copy)]
pub(crate) enum Seed {
    Flat,
    Snapshot(u32),
    Empty(u32),
    Unbounded,
}

impl Seed {
    /// A reported version needs the seed before retained writes. A later snapshot
    /// preserves the value but loses the block that wrote it.
    pub(crate) fn at(facts: &Published, block: u32, provenance: Provenance) -> u32 {
        if provenance == Provenance::Reported
            && !crate::state::kept::holding::flat_available(facts, block)
            && facts.complete.is_some_and(|first| first <= block)
        {
            facts.first_write().saturating_sub(1).min(block)
        } else {
            block
        }
    }

    pub(crate) fn files(facts: &Published, entry: &Entry, at: u32) -> Self {
        match crate::state::kept::holding::source(facts, &facts.catalogue, entry, at) {
            HistoryAnchor::Snapshot(snapshot) => Self::Snapshot(snapshot.key.1),
            HistoryAnchor::Absent(at) => Self::Empty(at),
            HistoryAnchor::Unbounded => Self::Unbounded,
        }
    }

    /// A State owns the publication whose components its caller already holds.
    fn state(facts: &Published, entry: &Entry, block: u32, provenance: Provenance) -> Self {
        if crate::state::kept::holding::flat_available(facts, block) {
            return Self::Flat;
        }
        let at = Self::at(facts, block, provenance);
        Self::files(facts, entry, at)
    }

    fn source<'catalogue>(
        self,
        facts: &Published,
        catalogue: &'catalogue crate::store::Catalogue,
        entry: &Entry,
    ) -> (Option<u32>, Option<Catalogued<'catalogue>>) {
        match self {
            Self::Flat => (Some(facts.view.applied), None),
            Self::Snapshot(at) => {
                let file = crate::import::history::exact_snapshot(catalogue, entry, at)
                    .expect("the selected snapshot belongs to this publication");
                (Some(at), Some(file))
            }
            Self::Empty(at) => (Some(at), None),
            Self::Unbounded => (None, None),
        }
    }
}

/// What a cursor over the rows of one entry at one block reads.
pub(crate) struct Request {
    /// The entry read.
    pub entry: Entry,
    /// The block read at.
    pub block: u32,
    /// The prefixes of the keys read, in order, none of them starting another.
    pub prefixes: Arc<[Vec<u8>]>,
    /// The most one batch holds.
    pub limit: Limit,
    /// Whether the rows carry the block that wrote them.
    pub provenance: Provenance,
    /// The admission each batch's workspace is charged to.
    pub admit: shukuzo_core::memory::Charge,
}

/// One admitted batch of rows, holding its memory charge until dropped.
#[derive(Debug)]
pub struct Admitted<R> {
    rows: Vec<R>,
    charge: shukuzo_core::memory::Charge,
}

/// One admitted batch step together with its per-file read counters.
pub type AdmittedBatch<R> = Option<(Result<Admitted<R>, StoreError>, Vec<FileReads>)>;

impl<R> Admitted<R> {
    /// The rows in this batch.
    pub fn as_slice(&self) -> &[R] {
        &self.rows
    }

    /// Takes the rows together with the charge that keeps them admitted.
    pub fn into_parts(self) -> (Vec<R>, shukuzo_core::memory::Charge) {
        (self.rows, self.charge)
    }
}

/// The bytes one returned batch and its read counters hold on the heap.
fn batch_charge_bytes<R: StorageRow>(
    rows: &[R],
    capacity: usize,
    reads: &Reads,
) -> Result<usize, StoreError> {
    let mut total = capacity.checked_mul(size_of::<R>()).ok_or(StoreError::SizeOverflow)?;
    for row in rows {
        total = total
            .checked_add(file::raw::RowFacts::capacity(row))
            .ok_or(StoreError::SizeOverflow)?;
    }
    let read_bytes =
        reads.capacity().checked_mul(READ_ROW_BYTES).ok_or(StoreError::SizeOverflow)?;
    total.checked_add(read_bytes).ok_or(StoreError::SizeOverflow)
}

/// Whether `key` belongs to `entry`.
pub(crate) fn entry_holds(entry: &Entry, key: &[u8]) -> bool {
    !matches!(entry, Entry::Main(wanted) if *wanted != Entry::of(key))
}

/// A validated storage entry: either main storage or a named child trie.
#[derive(Clone, Copy)]
enum StorageEntry<'entry> {
    Main,
    Child(&'entry [u8]),
}

impl<'entry> StorageEntry<'entry> {
    fn try_from_entry(entry: &'entry Entry) -> Result<Self, StoreError> {
        match entry {
            Entry::Main(_) => Ok(Self::Main),
            Entry::Child(child) => Ok(Self::Child(child.as_ref())),
            Entry::Extrinsics | Entry::Index(_) => Err(StoreError::InvalidSource),
        }
    }

    const fn child(self) -> Option<&'entry [u8]> {
        match self {
            Self::Main => None,
            Self::Child(child) => Some(child),
        }
    }
}

/// Normalises an unbounded lower bound to the first of `prefixes`.
fn lower_bound<'bound>(
    from: &Bound<&'bound [u8]>,
    prefixes: &'bound [Vec<u8>],
) -> Bound<&'bound [u8]> {
    match (from, prefixes.first()) {
        (Bound::Unbounded, Some(prefix)) => Bound::Included(prefix),
        (bound, _) => *bound,
    }
}

/// Logical positions and admitted decoded tails; each batch releases its physical sources.
pub struct Rows<R: StorageRow> {
    core: Arc<Core>,
    entry: Entry,
    block: u32,
    prefixes: Arc<[Vec<u8>]>,
    from: Bound<Vec<u8>>,
    to: Bound<Vec<u8>>,
    limit: Limit,
    /// The next batch's row limit: the row limit, or for a growing cursor one row doubling to it.
    rows: usize,
    provenance: Provenance,
    seed: Seed,
    admit: shukuzo_core::memory::Charge,
    reserved: usize,
    ended: bool,
    reads: Reads,
    /// The publication this cursor reads for its whole life and the held part it reads over the
    /// block's files.
    layers: (Arc<crate::state::kept::Publication>, Arc<Branch>),
    /// A main-trie walk a caller continues across entries.
    held_cursor: Option<Cursor>,
    /// The sources the last batch merged, each at its saved head, which the next batch resumes
    /// while the publication they were opened from still serves the block.
    merge: Option<Box<Merge>>,
    hold: crate::store::Hold,
    /// The row type each batch hands out.
    handed: core::marker::PhantomData<fn() -> R>,
}

impl<R: StorageRow> fmt::Debug for Rows<R> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut shown = f.debug_struct("Rows");
        let _ = shown.field("chain", &self.core.chain.genesis_hash()).field("block", &self.block);
        shown.field("prefixes", &self.prefixes).field("ended", &self.ended).finish_non_exhaustive()
    }
}

/// A batch's sources kept for the next: the publication they were opened from, the boundary
/// they were cut at and the workspace they hold.
struct Merge {
    tables: Arc<Committed>,
    boundary: u32,
    inputs: Vec<Input<'static>>,
    bytes: usize,
    /// The buffer the next handed value is read into, unless the value it last held was kept.
    spare: Vec<u8>,
    lent: Lent,
}

/// The one decoding a merge lends its file sources, which decode one at a time, and the share of
/// it the merge admitted: the most the reader of any file opened so far takes, admitted once.
#[derive(Default)]
struct Lent {
    decoding: file::raw::paged::Decoding,
    admitted: usize,
}

/// A flat walk's head rows and, from its first long value on, its `values` rows, stepped beside
/// them, for either trie namespace; a child trie's walk holds the trie's name.
type FlatRows = Either<
    (FlatRange<crate::state::flat::Row<'static>>, Option<Box<FlatRange<&'static [u8]>>>),
    (Vec<u8>, ChildRange<crate::state::flat::Row<'static>>, Option<Box<ChildRange<&'static [u8]>>>),
>;

type FlatRange<V> = redb::Range<'static, &'static [u8], V>;

type ChildRange<V> = redb::Range<'static, (&'static [u8], &'static [u8]), V>;

/// A flat row's key and value guards, for either trie namespace.
type FlatHead = Either<
    (
        redb::AccessGuard<'static, &'static [u8]>,
        redb::AccessGuard<'static, crate::state::flat::Row<'static>>,
    ),
    (
        redb::AccessGuard<'static, (&'static [u8], &'static [u8])>,
        redb::AccessGuard<'static, crate::state::flat::Row<'static>>,
    ),
>;

/// The key a flat head holds, past its child trie's name where it is a child's.
fn flat_key(row: &FlatHead) -> &[u8] {
    match row {
        Either::Left((key, _)) => key.value(),
        Either::Right((key, _)) => key.value().1,
    }
}

fn flat_value(row: &FlatHead) -> crate::state::flat::Row<'_> {
    match row {
        Either::Left((_, row)) | Either::Right((_, row)) => row.value(),
    }
}

/// The value of the head row `row` of a flat state read through `view`: the row's own, or its
/// `values` row.
fn flat_bytes<'row>(
    view: &'row crate::store::view::View,
    row: &'row FlatHead,
) -> Result<crate::state::flat::Payload<'row>, StoreError> {
    match row {
        Either::Left((key, head)) => {
            crate::state::flat::value(view.values()?, key.value(), &head.value())
        }
        Either::Right((key, head)) => {
            crate::state::flat::value(view.child_values()?, key.value(), &head.value())
        }
    }
}

/// A head row at the merge's selected position and the view it was read through, whose
/// `values` a long value is read from only when the value is asked for.
pub(crate) struct FlatPosition {
    row: FlatHead,
    view: Arc<crate::store::view::View>,
}

impl FlatPosition {
    /// The exact storage key, without the child trie's name.
    pub(crate) fn key(&self) -> &[u8] {
        flat_key(&self.row)
    }

    /// The value and hash bit of the selected row.
    pub(crate) fn value(&self) -> Result<crate::state::flat::Payload<'_>, StoreError> {
        flat_bytes(&self.view, &self.row)
    }

    /// The row's value as the trie holds it: a stored value hash is the trie's, and `values` is
    /// read only for a long value the trie keeps inline.
    pub(crate) fn payload<F: FnOnce(usize) -> Result<(), StoreError>>(
        &self,
        admit: F,
    ) -> Result<crate::nodes::head::Payload, StoreError> {
        let row = flat_value(&self.row);
        if row.hashed
            && let Some(payload) = crate::state::tries::row_payload(&row)
        {
            return Ok(payload);
        }
        let value = self.value()?;
        let stored = value.get();
        admit(stored.bytes.len())?;
        Ok(crate::nodes::head::stored(&stored))
    }
}

/// One source of a batch's merge and whether it has ended.
pub(crate) struct Input<'file> {
    source: Source<'file>,
    /// Whether the source holds no key after its last head.
    ended: bool,
}

const _: () = assert!(size_of::<Input<'static>>() == 728, "each merge input occupies 728 bytes");

impl fmt::Debug for Input<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Input").field("ended", &self.ended).finish_non_exhaustive()
    }
}

/// A batch's selected row, a place in a held branch, a flat guard or a winning file run.
pub(crate) enum Handed<R> {
    Row(R),
    Flat { row: FlatPosition, bytes: usize },
    Held { place: Place, bytes: usize },
    Walked { source: usize, run: file::raw::paged::Walked },
}

/// A source of a point merge, each holding at most one head: the least key at or after the
/// cursor with a version it serves.
enum Source<'file> {
    Flat(Flat),
    Held(Held),
    Keys(Keys<'file>),
    Fenced(Fenced),
    Indexed(Indexed),
}

/// The entry's head rows, where the flat state serves the block.
pub(crate) struct Flat {
    capacity: usize,
    native: FlatRows,
    /// The view the rows are read through, whose `values` a long value is read from.
    view: Arc<crate::store::view::View>,
    /// The least row, the block it reports and its length, its value read only if its key wins;
    /// the length of a long value's row counts its hash.
    head: Option<(FlatHead, u32, usize)>,
}

/// The held part's writes walked in key order. A value is read only when its key wins.
struct Held {
    branch: Arc<Branch>,
    cursor: Cursor,
    /// Whether the cursor stands at a key this source serves.
    stands: bool,
    capacity: usize,
}

/// A closed range's Keys or a snapshot's, walked in key order from its fence: each run's version
/// at or before the block is chosen from its entry, and its value read only when its key wins the
/// merge.
struct Keys<'file> {
    identity: crate::File,
    snapshot: bool,
    pages: file::raw::paged::Pages<'file>,
    next: Option<file::raw::paged::At>,
    /// The current page's upper-bound result; prefixes, upper key and window stay fixed for this
    /// source's walk, including when a retained merge resumes in another batch.
    bounds: Option<(u32, bool)>,
    /// The cursor's lower bound, until the walk passes it within its first page.
    from: Bound<Vec<u8>>,
    /// The blocks whose versions this source serves; earlier ones are the snapshot's.
    window: file::raw::paged::Window,
    /// The least run at or after the cursor with a version this source serves, with its chosen
    /// `(block, payload)`.
    head: Option<(file::raw::paged::Walked, u32, usize)>,
    capacity: usize,
}

/// A closed range's Keys or a snapshot's, not yet opened: its region's kept fences place its
/// first key after the cursor's bound, so it opens only when the merge reaches that key, and one
/// the merge never reaches costs no reader.
struct Fenced {
    /// The file's hold, its region and the reads finding it, which its opening takes.
    opening: Option<(crate::pin::Pin<'static>, Arc<crate::pin::CheckedRegion>, file::raw::Reads)>,
    window: file::raw::paged::Window,
}

/// An unapplied file range's kept segments as one source: each key's latest version at or before
/// the block from its key index, read from the one segment holding it, holding one segment's
/// reader at a time.
struct Indexed {
    keys: crate::state::index::KeyIndex,
    /// The cursor's lower bound, then the last key walked: the head's, while it has one.
    from: Bound<Vec<u8>>,
    /// The head's version in the reader's segment, whose value is read only if it wins.
    head: Option<file::raw::paged::Selected>,
    /// The open segment's first block, its file and its reader.
    reader: Option<(u32, crate::File, file::raw::paged::Pages<'static>)>,
    /// What its readers hold between reads, admitted for the largest.
    workspace: usize,
    capacity: usize,
    /// The counters of the readers released.
    reads: Reads,
}

impl<R: StorageRow> Rows<R> {
    pub(crate) fn new(
        core: Arc<Core>,
        _chain: &H256,
        request: Request,
        hold: crate::store::Hold,
        publication: Arc<crate::state::kept::Publication>,
    ) -> Self {
        let Request { entry, block, prefixes, limit, provenance, admit } = request;
        let seed = Seed::state(&publication.committed().published, &entry, block, provenance);
        let branch = Arc::clone(publication.layers(block).branch);
        Self {
            core,
            entry,
            block,
            prefixes,
            from: Bound::Unbounded,
            to: Bound::Unbounded,
            limit,
            rows: limit.rows,
            provenance,
            seed,
            admit,
            reserved: 0,
            ended: false,
            reads: Vec::new(),
            layers: (publication, branch),
            held_cursor: None,
            merge: None,
            hold,
            handed: core::marker::PhantomData,
        }
    }

    /// The next batch's row limit.
    pub(crate) fn batch(&self) -> usize {
        self.rows
    }

    /// Whether `key` starts with a prefix this cursor reads.
    pub(crate) fn reads(&self, key: &[u8]) -> bool {
        self.prefixes.iter().any(|prefix| key.starts_with(prefix))
    }

    pub(crate) fn seek(
        &mut self,
        from: &Bound<&[u8]>,
        to: &Bound<&[u8]>,
    ) -> Result<(), StoreError> {
        let (from, to) = (*from, *to);
        let unbounded =
            matches!(self.from, Bound::Unbounded) && matches!(self.to, Bound::Unbounded);
        if !unbounded || self.reserved != 0 || self.ended {
            return Err(StoreError::InvalidCursor);
        }
        let bytes = [from, to]
            .into_iter()
            .map(|bound| match bound {
                Bound::Included(key) | Bound::Excluded(key) => key.len(),
                Bound::Unbounded => 0,
            })
            .sum();
        self.admit.grow(bytes)?;
        let lower = lower_bound(&from, &self.prefixes);
        self.ended = crate::store::inverted(&lower, &to)
            || matches!((lower, to),
                (Bound::Included(first), Bound::Excluded(second))
                    | (Bound::Excluded(first), Bound::Included(second)) if first == second);
        self.from = from.map(Vec::from);
        self.to = to.map(Vec::from);
        Ok(())
    }

    /// Continues an already positioned held walk over this entry.
    pub(crate) fn continue_held(&mut self, cursor: Option<Cursor>) {
        self.held_cursor = cursor;
    }

    /// The held walk, still positioned at the first write of its following entry.
    pub(crate) fn take_held(&mut self) -> Option<Cursor> {
        self.held_cursor.take()
    }

    /// Lends the winning run's value through the source that walked it. A long or array value
    /// reuses the merge's spare buffer where one is available.
    pub(crate) fn value(
        &mut self,
        source: usize,
        walked: &file::raw::paged::Walked,
    ) -> Result<Option<file::raw::paged::WalkedBytes>, StoreError> {
        // reason: a batch hands walked runs only from a kept merge, which the next batch takes.
        let merge = self.merge.as_mut().expect("the handed batch's merge");
        let input = merge.inputs.get_mut(source).expect("a handed run's source is in the merge");
        let Source::Keys(keys) = &mut input.source else {
            unreachable!("a walked run's source walks Keys")
        };
        keys.pages.walked_position(&mut merge.lent.decoding, walked, &mut merge.spare)
    }

    /// Gives back a value this cursor handed out and its reader did not keep, for the next.
    pub(crate) fn recycle(&mut self, value: Vec<u8>) {
        if let Some(merge) = &mut self.merge {
            merge.spare = value;
        }
    }

    /// The next batch, its Keys winners handed as walked runs whose values [`Rows::value`] reads
    /// when the key is handed out; stops before draining when `lower` is given and the least raw
    /// next key lies below it.
    pub(crate) fn handed(&mut self, lower: Option<&[u8]>) -> Batch<Handed<R>> {
        self.next_batch(lower)
    }

    /// Reads `branch` over the block's files in place of the publication's held part.
    pub(crate) fn with_branch(mut self, branch: Arc<Branch>) -> Self {
        self.layers.1 = branch;
        self
    }

    /// Starts with a batch of `rows` and doubles each batch up to the row limit, so a reader that
    /// stops after its first keys has read at most twice as many rows as it took, plus one.
    pub(crate) fn growing(mut self, rows: usize) -> Self {
        self.rows = rows.clamp(1, self.limit.rows);
        self
    }

    fn next_admitted_row(&mut self) -> AdmittedBatch<R>
    where
        R: handout::Handout<R>,
    {
        let (rows, reads) = self.next_batch::<R>(None)?;
        let rows = match rows {
            Ok(rows) => rows,
            Err(error) => return Some((Err(error), reads)),
        };
        let retained = match batch_charge_bytes(&rows, rows.capacity(), &reads) {
            Ok(retained) => retained,
            Err(error) => return Some((Err(error), reads)),
        };
        if retained <= self.reserved {
            self.reserved -= retained;
        } else {
            if let Err(error) = self.admit.grow(retained - self.reserved) {
                return Some((Err(StoreError::from(error)), reads));
            }
            self.reserved = 0;
        }
        let charge = self.admit.split(retained);
        Some((Ok(Admitted { rows, charge }), reads))
    }

    fn next_batch<T: handout::Handout<R>>(&mut self, lower: Option<&[u8]>) -> Batch<T> {
        if self.ended {
            return None;
        }
        let result = self.read(lower);
        batch(&mut self.ended, result, mem::take(&mut self.reads))
    }

    /// The tables a batch reads, which the cursor's publication owns with their identities.
    fn tables(&self) -> Result<Arc<Committed>, StoreError> {
        Ok(Arc::clone(self.layers.0.at(self.block)?))
    }

    /// Moves the cursor past the last key a batch returned and doubles the next batch's rows.
    fn resume_after(&mut self, next: Option<Vec<u8>>) {
        if let Some(key) = next {
            self.from = Bound::Excluded(key);
            self.rows = self.rows.saturating_mul(2).min(self.limit.rows);
        }
    }

    fn read<T: handout::Handout<R>>(
        &mut self,
        continue_at: Option<&[u8]>,
    ) -> Result<Option<Vec<T>>, StoreError> {
        self.reads.clear();
        let tables = self.tables()?;
        let published = &*tables;
        self.hold.check(&published.published, self.block)?;
        crate::probe::reach(crate::probe::Site::TablesCaptured);
        // reason: a publication's files and tables are immutable, so sources opened from the
        // one still serving the block resume at their saved heads.
        let mut resumed =
            self.merge.take().filter(|merge| core::ptr::eq(Arc::as_ptr(&merge.tables), published));
        let counters = self.reads.capacity() * READ_ROW_BYTES;
        let (carried, spare, mut lent) = carried(resumed.as_deref_mut());
        let (mut used, mut handed) = (0_usize, 0_usize);
        batch_reserve(counters + carried, &mut used, &mut self.reserved, &mut self.admit)?;
        let (mut inputs, boundary, opened) = match resumed {
            Some(merge) => (merge.inputs, merge.boundary, None),
            None => {
                let (boundary, mut opened) =
                    open_view(published, &self.entry, self.block, self.seed, &mut |bytes| {
                        batch_reserve(bytes, &mut used, &mut self.reserved, &mut self.admit)
                    })?;
                opened.held = self.held_cursor.take();
                (Vec::new(), boundary, Some(opened))
            }
        };
        let from = self.from.as_ref().map(Vec::as_slice);
        let frame = Frame {
            provenance: self.provenance,
            published,
            branch: &self.layers.1,
            entry: &self.entry,
            block: self.block,
            prefixes: &self.prefixes,
            from: lower_bound(&from, &self.prefixes),
            to: self.to.as_ref().map(Vec::as_slice),
            longest: longest(&from, &self.prefixes),
            blocks_per_file: self.core.chain.blocks_per_file(),
            boundary,
            core: &self.core,
            continue_at,
        };
        let result = fill::<R, T, _>(
            &frame,
            &mut inputs,
            opened,
            Limit { rows: self.rows, bytes: self.limit.bytes },
            &mut lent,
            &mut |bytes| batch_reserve(bytes, &mut used, &mut self.reserved, &mut self.admit),
            &mut handed,
        );
        let last = result.as_ref().ok().and_then(Option::as_ref).and_then(|output| output.last());
        self.resume_after(last.map(|last| Vec::from(last.key(&self.layers.1))));
        measured(&mut inputs, &mut self.reads);
        // reason: the cursor holds its publication, so its sources stay open between batches. An
        // ended source stays: a run it handed reads its value through it.
        if matches!(result, Ok(Some(_))) {
            let bytes = used - counters - handed;
            self.merge = Some(Box::new(Merge { tables, boundary, inputs, bytes, spare, lent }));
        } else if matches!(result, Ok(None)) {
            self.held_cursor = inputs.into_iter().filter_map(Input::into_held).next();
        }
        result
    }
}

/// The bytes a resumed merge holds, the buffer its next handed value is read into and the
/// decoding it lends its sources.
fn carried(resumed: Option<&mut Merge>) -> (usize, Vec<u8>, Lent) {
    // reason: a merge opened afresh has no handed value to reuse.
    match resumed {
        Some(merge) => (merge.bytes, mem::take(&mut merge.spare), mem::take(&mut merge.lent)),
        None => (0, Vec::new(), Lent::default()),
    }
}

/// What one batch reads its sources through: the cursor's bounds, the read view it settled and
/// the boundary above which its sources merge.
struct Frame<'frame> {
    provenance: Provenance,
    published: &'frame Committed,
    /// The held part of the state read.
    branch: &'frame Arc<Branch>,
    /// The entry read.
    entry: &'frame Entry,
    /// The block read at.
    block: u32,
    /// The prefixes of the keys read, in order, none of them starting another.
    prefixes: &'frame [Vec<u8>],
    /// The cursor's lower bound.
    from: Bound<&'frame [u8]>,
    /// The cursor's upper bound.
    to: Bound<&'frame [u8]>,
    /// The longest key a source is opened or sought at, whose bytes each source admits.
    longest: &'frame [u8],
    /// The blocks of one file range.
    blocks_per_file: u32,
    boundary: u32,
    core: &'frame Core,
    /// Minimum raw head required to continue an existing merge without reseeking.
    continue_at: Option<&'frame [u8]>,
}

/// Where a key is among the keys a cursor reads.
enum Standing<'frame> {
    /// Under one of the prefixes.
    Within,
    /// Under none, before this next one.
    Before(&'frame [u8]),
    /// After every key read.
    Past,
}

impl<'frame> Frame<'frame> {
    /// Whether `key` belongs to the entry read.
    fn wanted(&self, key: &[u8]) -> bool {
        entry_holds(self.entry, key)
    }

    /// Where `key` is among the keys read.
    fn standing(&self, key: &[u8]) -> Standing<'frame> {
        let past = match self.to {
            Bound::Included(to) => key > to,
            Bound::Excluded(to) => key >= to,
            Bound::Unbounded => false,
        };
        // reason: no prefix starts another, so only the last one up to the key can start it.
        let next = self.prefixes.partition_point(|prefix| prefix.as_slice() <= key);
        let last = next.checked_sub(1).and_then(|last| self.prefixes.get(last));
        match (last, self.prefixes.get(next)) {
            _ if past => Standing::Past,
            (Some(prefix), _) if key.starts_with(prefix) => Standing::Within,
            (_, Some(prefix)) => Standing::Before(prefix),
            (_, None) => Standing::Past,
        }
    }

    /// The trie of the entry read.
    fn trie(&self) -> Result<Trie<'frame>, StoreError> {
        Ok(Trie::of(StorageEntry::try_from_entry(self.entry)?.child()))
    }
}

/// The longest of `prefixes` and the key of `from`.
fn longest<'bound>(from: &Bound<&'bound [u8]>, prefixes: &'bound [Vec<u8>]) -> &'bound [u8] {
    let from = match *from {
        Bound::Included(key) | Bound::Excluded(key) => key,
        Bound::Unbounded => &[],
    };
    prefixes
        .iter()
        .map(Vec::as_slice)
        .fold(from, |longest, prefix| if prefix.len() > longest.len() { prefix } else { longest })
}

/// The sources a batch's first read opens besides the entry's changes files: its snapshot file
/// and whether the flat rows are a source.
struct Opened<'catalogue> {
    snapshot: Option<Catalogued<'catalogue>>,
    flat: bool,
    held: Option<Cursor>,
}

/// The boundary above which a batch's first read merges its sources, with the sources it opens;
/// the bounds' bytes are admitted first.
fn open_view<'published, Reserve: FnMut(usize) -> Result<(), StoreError>>(
    published: &'published Committed,
    entry: &Entry,
    block: u32,
    seed: Seed,
    reserve: &mut Reserve,
) -> Result<(u32, Opened<'published>), StoreError> {
    let entry_bytes = crate::availability::entry_bytes(entry)?;
    let bound_bytes = entry_bytes.checked_mul(4).ok_or(StoreError::SizeOverflow)?;
    reserve(bound_bytes)?;
    let facts = &published.published;
    let flat = crate::state::kept::holding::flat_available(facts, block);
    let (boundary, snapshot) = if flat {
        (Some(facts.view.applied), None)
    } else {
        seed.source(facts, &facts.catalogue, entry)
    };
    let boundary = boundary.ok_or(StoreError::MissingHistory { block })?;
    Ok((boundary, Opened { snapshot, flat, held: None }))
}

/// Merges a batch's sources and hands the rows they win, at most `limit`: the rows and the bytes
/// of one batch. A batch that held any row admits its last key to the cursor's next bound.
fn fill<
    'frame,
    R: StorageRow,
    T: handout::Handout<R>,
    F: FnMut(usize) -> Result<(), StoreError>,
>(
    frame: &Frame<'frame>,
    inputs: &mut Vec<Input<'static>>,
    opened: Option<Opened<'frame>>,
    limit: Limit,
    lent: &mut Lent,
    reserve: &mut F,
    handed: &mut usize,
) -> Result<Option<Vec<T>>, StoreError> {
    open_sources(frame, inputs, opened, lent, reserve)?;
    for input in inputs.iter_mut() {
        if input.head().is_none() && !input.ended {
            input.advance::<R, _>(frame, lent, reserve)?;
        }
    }
    if let Some(lower) = frame.continue_at
        && inputs
            .iter()
            .filter_map(|input| input.head().map(|(key, _)| key))
            .min()
            .is_none_or(|head| head < lower)
    {
        return Ok(None);
    }
    let output = drain::<R, T, _>(frame, inputs, limit, lent, &mut *reserve, &mut *handed)?;
    let Some(last) = output.last() else { return Ok(None) };
    // reason: the cursor's bound replaces the last one; it is not the sources' carried
    // workspace, so a later batch does not count it again.
    let bytes = last.key(frame.branch).len();
    reserve(bytes)?;
    *handed += bytes;
    Ok(Some(output))
}

/// Steps the source at the top of the heap to its next head and restores the heap.
fn step<R: StorageRow, F: FnMut(usize) -> Result<(), StoreError>>(
    frame: &Frame<'_>,
    heap: &mut Heap,
    sources: &mut [Input<'static>],
    index: usize,
    lent: &mut Lent,
    reserve: &mut F,
) -> Result<(), StoreError> {
    let input = sources.get_mut(index).expect("a settled heap entry indexes an input");
    input.advance::<R, _>(frame, lent, reserve)?;
    heap.replace(sources);
    Ok(())
}

/// Pops the rows the merge hands from the heap of the sources that have a head.
fn drain<R: StorageRow, T: handout::Handout<R>, F: FnMut(usize) -> Result<(), StoreError>>(
    frame: &Frame<'_>,
    inputs: &mut [Input<'static>],
    bounds: Limit,
    lent: &mut Lent,
    reserve: &mut F,
    handed: &mut usize,
) -> Result<Vec<T>, StoreError> {
    let Limit { rows, bytes: limit } = bounds;
    // reason: the rows a batch holds are admitted ahead in doubling steps, so a batch calls the
    // admission once per doubling, not per row, and admits at most twice what it holds.
    let (mut held, mut prepaid) = (0_usize, 0_usize);
    let mut output = Vec::new();
    let mut bytes: usize = 0;
    reserve(inputs.len() * size_of::<usize>())?;
    *handed += inputs.len() * size_of::<usize>();
    let mut heap = Heap::with_capacity(inputs.len())?;
    for (index, input) in inputs.iter().enumerate() {
        if input.head().is_some() {
            heap.push(inputs, index);
        }
    }
    // Bound: open a fence or take the least key until the heap empties, a batch limit stops the
    // walk or a step fails.
    while let Some(first) = heap.first() {
        let input = inputs.get_mut(first).expect("a heap entry indexes an input");
        // reason: a fenced source opens once its first key is the least head; its fence orders
        // it before every version of that key.
        if matches!(input.source, Source::Fenced(_)) {
            step::<R, _>(frame, &mut heap, inputs, first, lent, reserve)?;
            continue;
        }
        // reason: the heap holds exactly the sources that have a row.
        let length = input.length::<R>().expect("a heap source holds a row");
        if !output.is_empty() && bytes.saturating_add(length) > limit {
            break;
        }
        let stop = output.len() + 1 >= rows || bytes.saturating_add(length) >= limit;
        let row = T::take(input, first, length, &mut lent.decoding, reserve)?;
        // reason: the row holds what its source walked, so it is admitted before that source
        // walks its next head beside it.
        let holds = 3 * size_of::<T>() + row.capacity(output.last());
        if holds > prepaid {
            let ahead = holds.max(held);
            reserve(ahead)?;
            *handed += ahead;
            prepaid += ahead;
        }
        prepaid -= holds;
        held += holds;
        // reason: a stepped source replaces the top in place and sinks to its next head's place;
        // one that ends, or a batch that stops, leaves the heap.
        if stop {
            heap.pop(inputs);
        } else {
            step::<R, _>(frame, &mut heap, inputs, first, lent, reserve)?;
        }
        // reason: the top orders the newest version of the least key first, so every other
        // source at this key holds an older version; a source whose next head is back on top
        // holds a later key, so no other source holds this one.
        // Bound: advance or remove each older head until the key changes, the winner returns, the
        // heap empties or a step fails.
        while let Some(older) = heap.first()
            && older != first
            && merge::head(inputs, older).0 == row.key(frame.branch)
        {
            inputs.get_mut(older).expect("a heap entry indexes an input").release();
            if stop {
                heap.pop(inputs);
            } else {
                step::<R, _>(frame, &mut heap, inputs, older, lent, reserve)?;
            }
        }
        bytes = bytes.checked_add(row.bytes()).ok_or(StoreError::SizeOverflow)?;
        output.push(row);
        if output.len() >= rows || bytes >= limit {
            break;
        }
    }
    Ok(output)
}

/// One batch of a stream from its read, ending the stream on an error or after the last rows; an
/// end that read something still hands out those reads.
fn batch<T, Counted: Default + PartialEq>(
    ended: &mut bool,
    result: Result<Option<Vec<T>>, StoreError>,
    reads: Counted,
) -> Option<(Result<Vec<T>, StoreError>, Counted)> {
    match result {
        Ok(Some(rows)) => Some((Ok(rows), reads)),
        Ok(None) => {
            *ended = true;
            if reads != Counted::default() { Some((Ok(Vec::new()), reads)) } else { None }
        }
        Err(error) => {
            *ended = true;
            Some((Err(error), reads))
        }
    }
}

/// Opens the sources a batch merges above the frame's boundary the first time it reads: the
/// entry's flat rows where they are a source, its changes files and snapshot, and the
/// held part and the key indexes of the unapplied ranges.
fn open_sources<'frame, F: FnMut(usize) -> Result<(), StoreError>>(
    frame: &Frame<'frame>,
    inputs: &mut Vec<Input<'static>>,
    opened: Option<Opened<'frame>>,
    lent: &mut Lent,
    reserve: &mut F,
) -> Result<(), StoreError> {
    let Some(Opened { snapshot, flat, held }) = opened else { return Ok(()) };
    if flat {
        inputs.push(Input { source: Source::Flat(flat_rows(frame, reserve)?), ended: false });
    } else {
        open_files(frame, inputs, snapshot, lent, reserve)?;
    }
    open_held(frame, inputs, held, reserve)?;
    open_indexed(frame, inputs, reserve)
}

/// Opens the entry's changes files and snapshot as sources, each from the bounds and one
/// admission.
fn open_files<'frame, F: FnMut(usize) -> Result<(), StoreError>>(
    frame: &Frame<'frame>,
    inputs: &mut Vec<Input<'static>>,
    snapshot: Option<Catalogued<'frame>>,
    lent: &mut Lent,
    reserve: &mut F,
) -> Result<(), StoreError> {
    let (entry, block) = (frame.entry, frame.block);
    let (chain, blocks_per_file) = (frame.core.chain.genesis_hash(), frame.blocks_per_file);
    let (published, boundary) = (frame.published, frame.boundary);
    files(
        &published.published,
        entry,
        block,
        snapshot,
        boundary,
        blocks_per_file,
        |kind, first, record, lower, kept| {
            // reason: the files an unapplied range's key index names are one source, through
            // that index.
            if crate::state::index::indexed(
                &record.record().range,
                published.published.view.applied,
            ) && crate::state::index::covering(&published.published.indexes, first).is_some()
            {
                return Ok(());
            }
            reserve(3 * size_of::<Input<'static>>() + 3 * READ_ROW_BYTES)?;
            // reason: the source outlives this batch's borrow of the publication.
            let held = record.held(&chain, kind).owned();
            // reason: a changes file's range record keeps its region once its checked row does;
            // a snapshot's is found through its directory.
            let (region, opening) = match kept.map(|kept| (kept, kept.region())) {
                Some((_, Some(region))) => (Arc::clone(region), file::raw::Reads::default()),
                Some((kept, None)) => kept.find(&chain)?,
                None => held.region()?,
            };
            let window = file::raw::paged::Window { lower, block };
            let opened = (held, region, opening);
            let source = file_source(opened, frame, window, lent, reserve)?;
            if let Some(source) = source {
                inputs.push(Input { source, ended: false });
            }
            Ok(())
        },
    )
}

/// The source of a file opened as `opened`, its hold, region and the reads finding it, walked
/// within the bounds of `frame` over the versions in `window`: fenced while the region's kept
/// fences place its first key after `from`, none when they hold no key within the bounds.
fn file_source<F: FnMut(usize) -> Result<(), StoreError>>(
    opened: (crate::pin::Pin<'static>, Arc<crate::pin::CheckedRegion>, file::raw::Reads),
    frame: &Frame<'_>,
    window: file::raw::paged::Window,
    lent: &mut Lent,
    reserve: &mut F,
) -> Result<Option<Source<'static>>, StoreError> {
    // reason: the kept fences tell, with no reader, whether the region holds a key in the
    // cursor's bounds and whether its first key is after the cursor's bound.
    let fenced = match opened.1.bounds().get().map(Option::as_ref) {
        None => false,
        Some(None) => return Ok(None),
        Some(Some(bounds)) => {
            let (first, last) = (&*bounds.first, &*bounds.last);
            let (past, from) = match frame.from {
                Bound::Included(from) => (from > last, from),
                Bound::Excluded(from) => (from >= last, from),
                // reason: only a cursor of no prefix has no lower bound, and it reads no key.
                Bound::Unbounded => return Ok(None),
            };
            let beyond = match frame.standing(from.max(first)) {
                Standing::Within => false,
                Standing::Before(prefix) => prefix > last,
                Standing::Past => true,
            };
            if past || beyond {
                return Ok(None);
            }
            from < first
        }
    };
    if fenced {
        return Ok(Some(Source::Fenced(Fenced { opening: Some(opened), window })));
    }
    reserve(frame.longest.len())?;
    let start = frame.from.map(Vec::from);
    let (held, region, opening) = opened;
    Ok(Some(Source::Keys(Keys::open(held, &region, opening, start, window, lent, reserve)?)))
}

/// Opens the held part as a source, unless it wrote nothing in the entry's trie.
fn open_held<F: FnMut(usize) -> Result<(), StoreError>>(
    frame: &Frame<'_>,
    inputs: &mut Vec<Input<'static>>,
    cursor: Option<Cursor>,
    reserve: &mut F,
) -> Result<(), StoreError> {
    let trie = frame.trie()?;
    if !frame.branch.wrote(trie) {
        return Ok(());
    }
    reserve(3 * size_of::<Input<'static>>())?;
    let cursor = match cursor {
        Some(cursor) => cursor,
        None => {
            reserve(Cursor::bytes())?;
            frame.branch.cursor(trie, &frame.from)
        }
    };
    inputs.push(Input {
        source: Source::Held(Held {
            branch: Arc::clone(frame.branch),
            cursor,
            stands: false,
            capacity: 0,
        }),
        ended: false,
    });
    Ok(())
}

/// Opens the key indexes of the unapplied ranges as sources.
fn open_indexed<F: FnMut(usize) -> Result<(), StoreError>>(
    frame: &Frame<'_>,
    inputs: &mut Vec<Input<'static>>,
    reserve: &mut F,
) -> Result<(), StoreError> {
    let (entry, block) = (frame.entry, frame.block);
    let (published, boundary) = (frame.published, frame.boundary);
    for (&first, index) in published.published.indexes.iter().rev() {
        if first > block || index.last().is_none_or(|last| last <= boundary) {
            continue;
        }
        let Some(keys) = index.keys(entry) else { continue };
        reserve(3 * size_of::<Input<'static>>() + frame.longest.len())?;
        inputs.push(Input {
            source: Source::Indexed(Indexed {
                keys: keys.clone(),
                from: frame.from.map(Vec::from),
                head: None,
                reader: None,
                workspace: 0,
                capacity: 0,
                reads: Reads::new(),
            }),
            ended: false,
        });
    }
    Ok(())
}

/// Charges `bytes` more to a batch that has used `used`, and reserves from `admit` what its use
/// passes beyond `reserved`.
fn batch_reserve(
    bytes: usize,
    used: &mut usize,
    reserved: &mut usize,
    admit: &mut shukuzo_core::memory::Charge,
) -> Result<(), StoreError> {
    *used = used.checked_add(bytes).ok_or(StoreError::SizeOverflow)?;
    if *used > *reserved {
        admit.grow(*used - *reserved)?;
        *reserved = *used;
    }
    Ok(())
}

/// Opens the entry's flat rows as a source, admitting the longest range its walk seeks.
fn flat_rows<F: FnMut(usize) -> Result<(), StoreError>>(
    frame: &Frame<'_>,
    reserve: &mut F,
) -> Result<Flat, StoreError> {
    let child = match frame.entry {
        Entry::Child(child) => {
            let prefix = sp_storage::well_known_keys::DEFAULT_CHILD_STORAGE_KEY_PREFIX;
            reserve(prefix.len() + child.len())?;
            Some([prefix, child.as_ref()].concat())
        }
        Entry::Main(_) | Entry::Extrinsics | Entry::Index(_) => None,
    };
    let longest = flat_range_bytes(child.as_ref(), &Bound::Included(frame.longest), &frame.to)?;
    reserve(3 * size_of::<Input<'static>>() + longest)?;
    let view = &frame.published.published.view;
    let native = flat_walk(view, child, &frame.from, &frame.to)?;
    Ok(Flat { capacity: 0, native, view: Arc::clone(view), head: None })
}

/// The head rows of the main trie, or of `child`'s, from `from` to `to`.
fn flat_walk(
    view: &crate::store::view::View,
    child: Option<Vec<u8>>,
    from: &Bound<&[u8]>,
    to: &Bound<&[u8]>,
) -> Result<FlatRows, StoreError> {
    Ok(match child {
        None => Either::Left((view.head()?.range::<&[u8]>((*from, *to))?, None)),
        Some(child) => {
            let rows = view.child_head()?.range((
                from.map(|key| (child.as_slice(), key)),
                to.map(|key| (child.as_slice(), key)),
            ))?;
            Either::Right((child, rows, None))
        }
    })
}

/// The bytes a flat range from `lower` to `upper` holds: each bound's, serialized and copied.
fn flat_range_bytes(
    child: Option<&Vec<u8>>,
    lower: &Bound<&[u8]>,
    upper: &Bound<&[u8]>,
) -> Result<usize, StoreError> {
    flat_bound_bytes(child, lower)?
        .checked_add(flat_bound_bytes(child, upper)?)
        .and_then(|bytes| bytes.checked_mul(2))
        .ok_or(StoreError::SizeOverflow)
}

/// The bytes redb holds for `bound` of a flat range: it serializes each variable tuple component
/// with at most five length bytes, then copies its encoded bound.
fn flat_bound_bytes(child: Option<&Vec<u8>>, bound: &Bound<&[u8]>) -> Result<usize, StoreError> {
    match bound {
        Bound::Unbounded => Ok(0),
        Bound::Included(key) | Bound::Excluded(key) => match child {
            None => Ok(key.len()),
            Some(child) => {
                let sum = key
                    .len()
                    .checked_add(child.len())
                    .and_then(|bytes| bytes.checked_add(NATIVE_TUPLE_LENGTH_BYTES));
                sum.ok_or(StoreError::SizeOverflow)
            }
        },
    }
}

/// The files of `wanted` a scan at `block` merges above its boundary: its changes files after the
/// boundary, from the range record by file range in catalogue order, then `snapshot`, its
/// snapshot at the boundary where the boundary is one.
fn files<
    'published,
    F: FnMut(
        &'published Kind,
        u32,
        &'published crate::pin::Kept,
        u32,
        Option<&'published crate::pin::RangeFile>,
    ) -> Result<(), StoreError>,
>(
    published: &'published Published,
    wanted: &Entry,
    block: u32,
    snapshot: Option<Catalogued<'published>>,
    at: u32,
    blocks_per_file: u32,
    mut receive: F,
) -> Result<(), StoreError> {
    // reason: a range's files hold only its blocks, so none before the boundary's range ends
    // after the boundary.
    for file in published.catalogue.sources(wanted, at / blocks_per_file..=block / blocks_per_file)
    {
        let ((kind, from), record) = file.row();
        if *from <= block && *record.record().range.blocks().end() > at {
            receive(kind, *from, record, at.saturating_add(1), Some(file))?;
        }
    }
    if let Some(Catalogued { key: (kind, from), held: record }) = snapshot {
        receive(kind, *from, record, *from, None)?;
    }
    Ok(())
}

impl Keys<'_> {
    /// A Keys source over `region` of `pin`'s file, found with the reads `opening`, its walk
    /// starting at `from` and serving the versions in `window`, decoding with the merge's `lent`
    /// decoding: the merge admits what the source holds and what its decoding takes beyond the
    /// share it admitted.
    fn open<F: FnMut(usize) -> Result<(), StoreError>>(
        pin: crate::pin::Pin<'static>,
        region: &crate::pin::CheckedRegion,
        opening: file::raw::Reads,
        from: Bound<Vec<u8>>,
        window: file::raw::paged::Window,
        lent: &mut Lent,
        reserve: &mut F,
    ) -> Result<Keys<'static>, StoreError> {
        let (workspace, held) = (pin.region_bytes(region)?, pin.held_bytes(region)?);
        reserve(held)?;
        grow(&mut lent.admitted, workspace - held, reserve)?;
        let identity = pin.file();
        let snapshot = matches!(pin.kind(), Kind::Storage(Storage::Snapshot(_)));
        let mut pages = pin.into_region(region, opening, workspace)?;
        let next = pages.walk_from(&mut lent.decoding, &from.as_ref().map(Vec::as_slice))?;
        Ok(Keys {
            identity,
            snapshot,
            pages,
            next,
            bounds: None,
            from,
            window,
            head: None,
            capacity: 0,
        })
    }

    /// Walks to the next run with a version this source serves.
    fn advance(
        &mut self,
        frame: &Frame<'_>,
        decoding: &mut file::raw::paged::Decoding,
    ) -> Result<(), StoreError> {
        let window = self.window;
        // Bound: pass runs and seek later prefixes until a wanted version, the upper bound, EOF
        // or an error.
        let head = loop {
            let Some(at) = self.next else { break None };
            // reason: a run with no version this source serves is passed without loading it,
            // unless its key ends the walk.
            let Some(walked) = self.pages.pass(
                decoding,
                at,
                window,
                |key: &[u8]| matches!(frame.standing(key), Standing::Past),
                &mut self.bounds,
            )?
            else {
                self.next = None;
                break None;
            };
            self.next = walked.next();
            let key = walked.key();
            if match &self.from {
                Bound::Included(from) => key < from.as_slice(),
                Bound::Excluded(from) => key <= from.as_slice(),
                Bound::Unbounded => false,
            } {
                continue;
            }
            if !matches!(self.from, Bound::Unbounded) {
                self.from = Bound::Unbounded;
            }
            match frame.standing(key) {
                Standing::Within if frame.wanted(key) => {}
                Standing::Within => continue,
                Standing::Before(prefix) => {
                    let from = Bound::Included(prefix);
                    self.next = self.pages.walk_from(decoding, &from)?;
                    self.from = from.map(Vec::from);
                    continue;
                }
                Standing::Past => {
                    self.next = None;
                    break None;
                }
            }
            if let Some((version, payload)) = walked.chosen()
                && version >= window.lower
            {
                break Some((walked, version, payload));
            }
        };
        self.head = head;
        Ok(())
    }

    fn head(&self) -> Option<(&[u8], u32)> {
        self.head.as_ref().map(|(walked, block, _)| (walked.key(), *block))
    }

    fn length(&self) -> Option<usize> {
        self.head.as_ref().map(|(walked, _, payload)| walked.key().len() + *payload)
    }

    fn take<R: StorageRow, F: FnMut(usize) -> Result<(), StoreError>>(
        &mut self,
        decoding: &mut file::raw::paged::Decoding,
        reserve: &mut F,
    ) -> Result<R, StoreError> {
        // reason: the merge takes only a source that has a head.
        let (walked, _, payload) = self.head.take().expect("a merge source holds a row");
        let required = walked
            .key()
            .len()
            .checked_mul(3)
            .and_then(|bytes| bytes.checked_add(payload))
            .ok_or(StoreError::SizeOverflow)?;
        grow(&mut self.capacity, required, reserve)?;
        let row = self.pages.walked_row::<R>(decoding, &walked, required)?;
        Ok(if self.snapshot { row.seed() } else { row })
    }
}

impl Fenced {
    /// The source's first key, ordered before every version of that key.
    fn head(&self) -> Option<(&[u8], u32)> {
        let (_, region, _) = self.opening.as_ref()?;
        // reason: a region is fenced only once its bounds are kept with a row.
        let bounds = region.bounds().get().and_then(Option::as_ref);
        Some((&bounds.expect("a fenced region holds its fences").first, u32::MAX))
    }

    /// Opens the source's Keys walk from its first key.
    fn open<F: FnMut(usize) -> Result<(), StoreError>>(
        &mut self,
        lent: &mut Lent,
        reserve: &mut F,
    ) -> Result<Keys<'static>, StoreError> {
        // reason: a fenced source holds its opening until it opens, once.
        let (held, region, reads) = self.opening.take().expect("a fenced source's opening");
        Keys::open(held, &region, reads, Bound::Unbounded, self.window, lent, reserve)
    }
}

impl Flat {
    /// Steps to the next row under a prefix. A row is decoded once here and once more only if its
    /// key wins.
    fn advance<R: StorageRow>(&mut self, frame: &Frame<'_>) -> Result<(), StoreError> {
        self.head = None;
        // Bound: each pass takes the next row or seeks a later prefix.
        loop {
            let row = match &mut self.native {
                Either::Left((rows, _)) => rows.next().transpose()?.map(Either::Left),
                Either::Right((child, rows, _)) => match rows.next().transpose()? {
                    Some((key, row)) if key.value().0 == child.as_slice() => {
                        Some(Either::Right((key, row)))
                    }
                    Some(_) | None => None,
                },
            };
            let Some(row) = row else { return Ok(()) };
            let key = flat_key(&row);
            match frame.standing(key) {
                Standing::Within if frame.wanted(key) => {}
                Standing::Within | Standing::Past => return Ok(()),
                Standing::Before(prefix) => {
                    let child = match &mut self.native {
                        Either::Left(_) => None,
                        Either::Right((child, _, _)) => Some(mem::take(child)),
                    };
                    self.native =
                        flat_walk(&self.view, child, &Bound::Included(prefix), &frame.to)?;
                    continue;
                }
            }
            let value = flat_value(&row);
            // reason: a value-only row orders at the applied block, below every later indexed
            // or held write or deletion; only a block projection reads its write.
            let written = match frame.provenance {
                Provenance::Reported => value.history.block,
                Provenance::Applied => frame.published.published.view.applied,
            };
            let held = StorageBytes { hashed: value.hashed, bytes: value.payload() };
            let length = key.len() + R::payload_bytes(Some(held));
            self.head = Some((row, written, length));
            return Ok(());
        }
    }

    fn head(&self) -> Option<(&[u8], u32)> {
        self.head.as_ref().map(|(row, written, _)| (flat_key(row), *written))
    }

    fn length(&self) -> Option<usize> {
        self.head.as_ref().map(|(_, _, length)| *length)
    }

    fn take<R: StorageRow, F: FnMut(usize) -> Result<(), StoreError>>(
        &mut self,
        reserve: &mut F,
    ) -> Result<R, StoreError> {
        let (row, written, required) = self.take_head(reserve)?;
        let key = flat_key(&row);
        // reason: a key projection decodes no value.
        if !R::VALUES {
            return R::storage(key, written, Some(StorageBytes::default()), required);
        }
        let value = crate::state::flat::held(&flat_value(&row), || self.out(key, reserve))?;
        let value = value.get();
        // reason: the head's length counted a long value's hash; its value is admitted here.
        let required =
            projection_bytes(key.len(), key.len() + R::payload_bytes(Some(value)))?.max(required);
        grow(&mut self.capacity, required, reserve)?;
        R::storage(key, written, Some(value), required)
    }

    /// The `values` row of `key`, whose head row holds a long value: the walk's next row at or
    /// after `key`. Rows it steps over are of keys that lost the merge or were filtered; a later
    /// row, another child's, or none leaves `key` without its row.
    fn out<F: FnMut(usize) -> Result<(), StoreError>>(
        &mut self,
        key: &[u8],
        reserve: &mut F,
    ) -> Result<Option<redb::AccessGuard<'static, &'static [u8]>>, StoreError> {
        match &mut self.native {
            Either::Left((_, values)) => {
                let values = match values {
                    Some(values) => values,
                    None => {
                        let bounds =
                            flat_range_bytes(None, &Bound::Included(key), &Bound::Unbounded)?;
                        reserve(size_of::<FlatRange<&[u8]>>() + bounds)?;
                        values.insert(Box::new(self.view.values()?.range::<&[u8]>(key..)?))
                    }
                };
                next_out(values.as_mut(), |at| at.value().cmp(key))
            }
            Either::Right((child, _, values)) => {
                let values = match values {
                    Some(values) => values,
                    None => {
                        let lower = Bound::Included(key);
                        let bounds = flat_range_bytes(Some(&*child), &lower, &Bound::Unbounded)?;
                        reserve(size_of::<ChildRange<&[u8]>>() + bounds)?;
                        let range = self.view.child_values()?.range((child.as_slice(), key)..)?;
                        values.insert(Box::new(range))
                    }
                };
                next_out(values.as_mut(), |at| at.value().cmp(&(child.as_slice(), key)))
            }
        }
    }

    /// Admits the row's storage projection before handing its guards to the cursor.
    fn take_head<F: FnMut(usize) -> Result<(), StoreError>>(
        &mut self,
        reserve: &mut F,
    ) -> Result<(FlatHead, u32, usize), StoreError> {
        let (row, written, bytes) = self.head.take().expect("a merge source holds a row");
        let required = projection_bytes(flat_key(&row).len(), bytes)?;
        grow(&mut self.capacity, required, reserve)?;
        Ok((row, written, required))
    }
}

/// The next `values` row from `values` whose key `order` places at the wanted key, stepping over
/// those before it; none where the next one is after it.
fn next_out<K: redb::Key + 'static, F: Fn(&redb::AccessGuard<'static, K>) -> Ordering>(
    values: &mut redb::Range<'static, K, &'static [u8]>,
    order: F,
) -> Result<Option<redb::AccessGuard<'static, &'static [u8]>>, StoreError> {
    for row in values {
        let (at, value) = row?;
        match order(&at) {
            Ordering::Less => {}
            Ordering::Equal => return Ok(Some(value)),
            Ordering::Greater => return Ok(None),
        }
    }
    Ok(None)
}

/// The key at each side of the conversion and the selected row's own key and payload.
fn projection_bytes(key: usize, row: usize) -> Result<usize, StoreError> {
    key.checked_mul(2).and_then(|bytes| bytes.checked_add(row)).ok_or(StoreError::SizeOverflow)
}

impl Held {
    /// Steps to the first key whose newest write follows the snapshot or interval base.
    fn advance(&mut self, frame: &Frame<'_>) -> Result<(), StoreError> {
        self.stands = false;
        // Bound: each pass consumes one held key, seeks a later prefix or stops at the first
        // match or upper bound.
        while let Some((key, place)) = self.cursor.write() {
            match frame.standing(key) {
                Standing::Within => {
                    if frame.wanted(key) && place.number() > frame.boundary {
                        self.stands = true;
                        break;
                    }
                    self.cursor.advance();
                }
                Standing::Before(prefix) => {
                    self.cursor = self.branch.cursor(frame.trie()?, &Bound::Included(prefix));
                }
                Standing::Past => break,
            }
        }
        Ok(())
    }

    /// The key this source stands at and its newest write.
    fn served(&self) -> Option<(&[u8], Place)> {
        if self.stands { self.cursor.write() } else { None }
    }

    fn head(&self) -> Option<(&[u8], u32)> {
        self.served().map(|(key, place)| (key, place.number()))
    }

    fn length<R: StorageRow>(&self) -> Option<usize> {
        let (key, place) = self.served()?;
        let value = crate::generation::value(self.branch.changes(place), place.item());
        Some(key.len() + R::payload_bytes(value))
    }

    /// Leaves the key this source stands at, which lost the merge.
    fn release(&mut self) {
        if self.stands {
            self.stands = false;
            self.cursor.advance();
        }
    }

    /// Admits the row's storage projection before handing its place to the cursor.
    fn take_place<F: FnMut(usize) -> Result<(), StoreError>>(
        &mut self,
        bytes: usize,
        reserve: &mut F,
    ) -> Result<Place, StoreError> {
        let (key, place) = self.served().expect("a merge source holds a row");
        let required = projection_bytes(key.len(), bytes)?;
        grow(&mut self.capacity, required, reserve)?;
        self.release();
        Ok(place)
    }

    fn take<R: StorageRow, F: FnMut(usize) -> Result<(), StoreError>>(
        &mut self,
        reserve: &mut F,
    ) -> Result<R, StoreError> {
        // reason: the merge takes only a source that has a head.
        let (key, place) = self.served().expect("a merge source holds a row");
        let mut capacity = self.capacity;
        let row = held_row(&self.branch, key, place, &mut capacity, reserve)?;
        self.capacity = capacity;
        self.release();
        Ok(row)
    }
}

/// The row of `key`'s write at `place` in `branch`, admitted beyond `capacity`.
fn held_row<R: StorageRow, F: FnMut(usize) -> Result<(), StoreError>>(
    branch: &Branch,
    key: &[u8],
    place: Place,
    capacity: &mut usize,
    reserve: &mut F,
) -> Result<R, StoreError> {
    let value = crate::generation::value(branch.changes(place), place.item());
    let required = key
        .len()
        .checked_mul(3)
        .and_then(|bytes| bytes.checked_add(R::payload_bytes(value)))
        .ok_or(StoreError::SizeOverflow)?;
    let mut grown = *capacity;
    grow(&mut grown, required, reserve)?;
    let row = R::storage(key, place.number(), value, required)?;
    *capacity = grown;
    Ok(row)
}

impl Indexed {
    /// Opens the indexed changes segment starting at `segment`, reusing its cached region.
    fn open_segment<F: FnMut(usize) -> Result<(), StoreError>>(
        &mut self,
        frame: &Frame<'_>,
        segment: u32,
        lent: &mut Lent,
        reserve: &mut F,
    ) -> Result<(), StoreError> {
        let key = (Kind::Storage(Storage::Changes(frame.entry.clone())), segment);
        let Some(range_file) = frame.published.published.catalogue.changes(&key) else {
            return Err(StoreError::MissingSegment { block: segment });
        };
        if let Some((_, file, pages)) = self.reader.take() {
            add(&mut self.reads, &file, pages.reads(), reserve)?;
        }
        let chain = frame.core.chain.genesis_hash();
        let ((kind, _), kept) = range_file.row();
        let (region, opening) = match range_file.region() {
            Some(region) => (Arc::clone(region), file::raw::Reads::default()),
            None => range_file.find(&chain)?,
        };
        // reason: the source outlives this call's borrow of the publication, so its reader keeps
        // a clone of the segment's identity.
        let pin = kept.held(&chain, kind).owned();
        let (bytes, held) = (pin.region_bytes(&region)?, pin.held_bytes(&region)?);
        grow(&mut self.workspace, held, reserve)?;
        grow(&mut lent.admitted, bytes - held, reserve)?;
        let file = pin.file();
        self.reader = Some((segment, file, pin.into_region(&region, opening, bytes)?));
        Ok(())
    }

    /// Steps to the next key whose latest version at or before the block this source serves,
    /// read from the segment its place names.
    fn advance<F: FnMut(usize) -> Result<(), StoreError>>(
        &mut self,
        frame: &Frame<'_>,
        lent: &mut Lent,
        reserve: &mut F,
    ) -> Result<(), StoreError> {
        let block = frame.block;
        let boundary = frame.boundary;
        // Bound: exclude each key until a version wins, the range ends or an error occurs.
        let head = loop {
            let Some((key, places)) = self
                .keys
                .range::<[u8], _>((self.from.as_ref().map(Vec::as_slice), Bound::Unbounded))
                .next()
            else {
                break None;
            };
            match frame.standing(key) {
                Standing::Within => {}
                Standing::Before(prefix) => {
                    self.from = Bound::Included(Vec::from(prefix));
                    continue;
                }
                Standing::Past => break None,
            }
            grow(&mut self.capacity, key.len(), reserve)?;
            // reason: the walk's last key replaces the bound in its own buffer.
            match &mut self.from {
                Bound::Excluded(last) => {
                    // reason: the bound grows exactly to the key admitted above, never by the
                    // vector's doubling.
                    last.clear();
                    let Ok(()) = last.try_reserve_exact(key.len()) else {
                        return Err(StoreError::OutOfMemory);
                    };
                    last.extend_from_slice(key);
                }
                Bound::Included(_) | Bound::Unbounded => {
                    self.from = Bound::Excluded(Vec::from(&**key));
                }
            }
            let Some(place) = crate::state::index::latest(places, block)
                .filter(|place| place.last > boundary)
                .copied()
            else {
                continue;
            };
            if self.reader.as_ref().is_none_or(|(held, _, _)| *held != place.segment) {
                self.open_segment(frame, place.segment, lent, reserve)?;
            }
            // reason: opened above for this place's segment.
            let (_, _, pages) = self.reader.as_mut().expect("the place's segment reader");
            let chosen = match place.array {
                Some(array) => pages.select_array(&mut lent.decoding, array, block)?,
                None => pages.select_at(&mut lent.decoding, place.at, block)?,
            };
            if let Some(chosen) = chosen.filter(|chosen| chosen.block() > boundary) {
                break Some(chosen);
            }
        };
        self.head = head;
        Ok(())
    }

    fn head(&self) -> Option<(&[u8], u32)> {
        let (Bound::Excluded(key), Some(selected)) = (&self.from, &self.head) else { return None };
        Some((key.as_slice(), selected.block()))
    }

    fn length(&self) -> Option<usize> {
        let (Bound::Excluded(key), Some(selected)) = (&self.from, &self.head) else { return None };
        Some(key.len() + selected.payload())
    }

    fn take<R: StorageRow, F: FnMut(usize) -> Result<(), StoreError>>(
        &mut self,
        decoding: &mut file::raw::paged::Decoding,
        reserve: &mut F,
    ) -> Result<R, StoreError> {
        // reason: the merge takes only a source that has a head, whose key is the walk's last
        // and whose version is in the reader's segment.
        let (Bound::Excluded(key), Some(selected), Some((_, _, pages))) =
            (&self.from, self.head.take(), self.reader.as_mut())
        else {
            unreachable!("a merge source holds a row")
        };
        let required = key
            .len()
            .checked_mul(3)
            .and_then(|bytes| bytes.checked_add(selected.payload()))
            .ok_or(StoreError::SizeOverflow)?;
        grow(&mut self.capacity, required, reserve)?;
        pages.row(decoding, key, &selected, required)
    }
}

impl Input<'_> {
    /// The least key this source holds and its version's block, whose value is read only if the
    /// key wins.
    pub(crate) fn head(&self) -> Option<(&[u8], u32)> {
        match &self.source {
            Source::Flat(flat) => flat.head(),
            Source::Held(held) => held.head(),
            Source::Keys(keys) => keys.head(),
            Source::Fenced(fenced) => fenced.head(),
            Source::Indexed(indexed) => indexed.head(),
        }
    }

    pub(crate) const fn fenced(&self) -> bool {
        matches!(self.source, Source::Fenced(_))
    }

    /// Gives the next entry the held walk.
    fn into_held(self) -> Option<Cursor> {
        match self.source {
            Source::Held(held) => Some(held.cursor),
            Source::Flat(_) | Source::Keys(_) | Source::Fenced(_) | Source::Indexed(_) => None,
        }
    }

    /// Advances through the captured source.
    fn advance<R: StorageRow, F: FnMut(usize) -> Result<(), StoreError>>(
        &mut self,
        frame: &Frame<'_>,
        lent: &mut Lent,
        reserve: &mut F,
    ) -> Result<(), StoreError> {
        match &mut self.source {
            Source::Flat(flat) => flat.advance::<R>(frame)?,
            Source::Held(held) => held.advance(frame)?,
            Source::Keys(keys) => keys.advance(frame, &mut lent.decoding)?,
            Source::Fenced(fenced) => {
                let mut keys = fenced.open(lent, reserve)?;
                keys.advance(frame, &mut lent.decoding)?;
                self.source = Source::Keys(keys);
            }
            Source::Indexed(indexed) => indexed.advance(frame, lent, reserve)?,
        }
        self.ended = self.head().is_none();
        Ok(())
    }

    /// The bytes the head's row counts: its key and native payload.
    fn length<R: StorageRow>(&self) -> Option<usize> {
        match &self.source {
            Source::Flat(flat) => flat.length(),
            Source::Held(held) => held.length::<R>(),
            Source::Keys(keys) => keys.length(),
            Source::Indexed(indexed) => indexed.length(),
            Source::Fenced(_) => None,
        }
    }

    /// Drops this source's head, which lost the merge: no value is read for it.
    fn release(&mut self) {
        match &mut self.source {
            Source::Flat(flat) => flat.head = None,
            Source::Held(held) => held.release(),
            Source::Keys(keys) => keys.head = None,
            Source::Indexed(indexed) => indexed.head = None,
            Source::Fenced(_) => {}
        }
    }

    /// The row of the key this source won the merge with, its value read now.
    fn take<R: StorageRow, F: FnMut(usize) -> Result<(), StoreError>>(
        &mut self,
        decoding: &mut file::raw::paged::Decoding,
        reserve: &mut F,
    ) -> Result<R, StoreError> {
        match &mut self.source {
            Source::Flat(flat) => flat.take(reserve),
            Source::Held(held) => held.take(reserve),
            Source::Keys(keys) => keys.take(decoding, reserve),
            Source::Indexed(indexed) => indexed.take(decoding, reserve),
            // reason: the merge opens a fenced source before its first key can win.
            Source::Fenced(_) => unreachable!("a merge takes an opened source"),
        }
    }
}

/// Admits the bytes a source's row needs beyond the `capacity` it already holds.
fn grow<F: FnMut(usize) -> Result<(), StoreError>>(
    capacity: &mut usize,
    required: usize,
    reserve: &mut F,
) -> Result<(), StoreError> {
    if required > *capacity {
        reserve(required - *capacity)?;
        *capacity = required;
    }
    Ok(())
}

/// Adds a released reader's counters to `reads`, its file's row admitted once.
fn add<F: FnMut(usize) -> Result<(), StoreError>>(
    reads: &mut Reads,
    file: &crate::File,
    read: &file::Reads,
    reserve: &mut F,
) -> Result<(), StoreError> {
    let row = match reads.iter().position(|row| row.file == *file) {
        Some(row) => row,
        None => {
            reserve(3 * READ_ROW_BYTES)?;
            reads.push(FileReads { file: *file, bytes: 0, payloads: 0, metadata: 0, cached: 0 });
            reads.len() - 1
        }
    };
    let FileReads { file: _, bytes, payloads, metadata: _, cached } =
        reads.get_mut(row).expect("a counter row was found or pushed");
    *bytes += read.requested_bytes;
    *payloads += read.unit_decodes;
    *cached += read.cache_hits;
    Ok(())
}

impl Rows<file::Row> {
    /// Whether the batches so far hold every row, which one ended by its limit does not tell.
    pub fn finished(&self) -> bool {
        self.merge.as_ref().is_none_or(|merge| merge.inputs.iter().all(|input| input.ended))
    }

    /// Returns the next batch together with the charge that keeps its rows admitted until dropped.
    pub fn next_admitted(&mut self) -> AdmittedBatch<file::Row> {
        self.next_admitted_row()
    }
}

#[cfg(any(test, feature = "testing"))]
impl<R: StorageRow + handout::Handout<R>> Iterator for Rows<R> {
    type Item = (Result<Vec<R>, StoreError>, Reads);
    fn next(&mut self) -> Option<Self::Item> {
        let (batch, reads) = self.next_admitted_row()?;
        match batch {
            Ok(Admitted { rows, charge }) => {
                self.reserved += charge.bytes();
                self.admit.absorb(charge);
                Some((Ok(rows), reads))
            }
            Err(error) => Some((Err(error), reads)),
        }
    }
}

pub(crate) mod handout;

/// A cursor's next batch and the reads it made, `None` once it ended.
pub(crate) type Batch<T> = Option<(Result<Vec<T>, StoreError>, Reads)>;

/// Per-file read counters: the file, bytes read, payload decodes and metadata frame decodes.
pub(crate) type Reads = Vec<FileReads>;

/// The bytes one counter row of [`Reads`] takes.
const READ_ROW_BYTES: usize = size_of::<FileReads>();

/// The file or flat row [`select`] chooses for one key at a block under a held selection.
pub(crate) enum Selected<'selection> {
    /// A physical flat write and the snapshot it supplies, if unchanged since that snapshot.
    Flat { row: crate::state::flat::Found, written: u32, snapshot: Option<u32> },
    /// A file a reader's selection holds, the block of the version it serves and, for a changes
    /// file, the version its open reader chose.
    Held {
        opened: &'selection mut crate::state::kept::Opened,
        written: u32,
        chosen: Option<file::raw::paged::Selected>,
    },
}

/// A catalogue entry: a file's identity and its held file.
#[derive(Clone, Copy)]
pub(crate) struct Catalogued<'catalogue> {
    /// The file's identity: its kind and first block.
    pub key: &'catalogue (Kind, u32),
    /// The held file.
    pub held: &'catalogue crate::pin::Kept,
}

/// The source serving `key`'s latest version at or before `block` through a reader's held
/// `selection`: the greatest version the key indexes of `published`'s unapplied ranges hold,
/// newest range first; else the key's flat row, whose value answers where its block is not after
/// `block`, and whose ranges otherwise name the closed range whose changes files hold the version;
/// unless the entry's snapshot at or before `block` is newer. A snapshot serves its own point as
/// the version (SHUKUZO 3.7). `None` is absence.
pub(crate) fn select<'selection>(
    lookup: &Lookup<'_, '_>,
    point: &EntryKey<'_>,
    block: u32,
    admit: &mut shukuzo_core::memory::Charge,
    mut stats: Option<&mut Reads>,
    selection: &'selection mut crate::state::kept::Selection,
) -> Result<Option<Selected<'selection>>, StoreError> {
    let Lookup { core, tables, catalogue, indexes, blocks_per_file } = *lookup;
    let entry = point.entry;
    admit.grow(2 * entry.encoded_size())?;
    let boundary = selection.boundary();
    let mut reading = Reading {
        core,
        tables,
        catalogue,
        indexes,
        point: *point,
        block,
        blocks_per_file,
        admit,
        boundary,
    };
    // A boundary at or after the block serves the point before any recorded version can.
    if boundary.is_some_and(|at| at >= block) {
        return Ok(selected_snapshot(selection));
    }
    let below = match reading.by_indexes(selection, &mut stats)? {
        ControlFlow::Break(chosen) => return Ok(reading.materialize(selection, chosen)),
        ControlFlow::Continue(below) => below,
    };
    let (last, before) = match reading.by_closed_range(selection, &mut stats, below)? {
        ControlFlow::Break(chosen) => return Ok(reading.materialize(selection, chosen)),
        ControlFlow::Continue(walked) => walked,
    };
    reading.by_flat(selection, &mut stats, last, before)
}

/// What a [`select`] looks a version up in: the store, a publication's tables, the catalogue,
/// file ranges and key indexes it reads, and the blocks of one file range.
#[derive(Clone, Copy)]
pub(crate) struct Lookup<'lookup, 'catalogue> {
    /// The store's core.
    pub core: &'lookup Core,
    /// The publication's tables.
    pub tables: &'lookup Committed,
    /// The catalogue the selected file borrows its record from.
    pub catalogue: &'catalogue crate::store::Catalogue,
    /// The key indexes of the unapplied ranges.
    pub indexes: &'lookup crate::state::index::Indexes,
    /// The blocks of one file range.
    pub blocks_per_file: u32,
}

/// A key of an entry, which a point read reads.
#[derive(Clone, Copy)]
pub(crate) struct EntryKey<'key> {
    /// The entry holding the key.
    pub entry: &'key Entry,
    /// The key read.
    pub key: &'key [u8],
}

/// A key and the block a point reads it at.
#[derive(Clone, Copy)]
struct KeyAt<'key> {
    /// The key read.
    key: &'key [u8],
    /// The block read at.
    block: u32,
}

/// What one [`select`] reads through: the point, the publication's tables and the entry's
/// boundary.
struct Reading<'reading, 'catalogue> {
    core: &'reading Core,
    tables: &'reading Committed,
    catalogue: &'catalogue crate::store::Catalogue,
    indexes: &'reading crate::state::index::Indexes,
    point: EntryKey<'reading>,
    block: u32,
    blocks_per_file: u32,
    admit: &'reading mut shukuzo_core::memory::Charge,
    boundary: Option<u32>,
}

/// A file-level hit before borrowing the opened file out of `Selection`.
struct HeldFile {
    at: usize,
    index: usize,
    chosen: file::raw::paged::Selected,
}

/// How a step of the walk below the block ends: the hit that answers (`None` means the snapshot),
/// or the last range left and the block below it, where the walk goes on.
type Continued = ControlFlow<Option<HeldFile>, (Option<u32>, u32)>;

/// The snapshot, which serves the point where no recorded version after it does.
fn selected_snapshot(reader: &mut crate::state::kept::Selection) -> Option<Selected<'_>> {
    reader.snapshot_file().map(|(from, file)| Selected::Held {
        opened: file,
        written: from,
        chosen: None,
    })
}

impl Reading<'_, '_> {
    /// Converts a file-level hit into a borrowed [`Selected`] from `selection`.
    fn materialize<'selection>(
        &self,
        selection: &'selection mut crate::state::kept::Selection,
        hit: Option<HeldFile>,
    ) -> Option<Selected<'selection>> {
        let Some(HeldFile { at, index, chosen }) = hit else {
            return selected_snapshot(selection);
        };
        if self.boundary.is_some_and(|bound| chosen.block() <= bound) {
            return selected_snapshot(selection);
        }
        Some(Selected::Held {
            opened: selection.file(at, index),
            written: chosen.block(),
            chosen: Some(chosen),
        })
    }

    // reason: a selection keeps its changes files' readers open, so a later key reads each again
    // without opening it.
    fn open_version(
        &self,
        opened_files: &mut crate::state::kept::Selection,
        range: u32,
        below: u32,
        tally: &mut Option<&mut Reads>,
    ) -> Result<Option<(usize, usize, file::raw::paged::Selected)>, StoreError> {
        let EntryKey { entry, key } = self.point;
        let (at, files) = opened_files.files(self.catalogue, entry, range)?;
        let mut chosen: Option<(usize, file::raw::paged::Selected)> = None;
        for (index, opened) in files.iter_mut().enumerate().rev() {
            let ((_, from), kept) = opened.row();
            if *from > below
                || chosen.as_ref().is_some_and(|(_, version)| {
                    *kept.record().range.blocks().end() <= version.block()
                })
            {
                continue;
            }
            let file = kept.record().file;
            let Some((reader, decoding)) = opened.open_if(self.core, |region, reads| {
                reader_wanted(region, key, &file, reads, tally)
            })?
            else {
                continue;
            };
            let found = reader.select(decoding, key, below);
            counted(tally, &file, &mem::take(reader.reads_mut()))?;
            if let Some(version) = found?
                && chosen.as_ref().is_none_or(|(_, held)| version.block() > held.block())
            {
                chosen = Some((index, version));
            }
        }
        Ok(chosen.map(|(index, version)| (at, index, version)))
    }

    /// The unapplied ranges' key indexes hold every version above the closed ranges: the newest
    /// range with a place at or before the block holds the latest version. Where none answers,
    /// the walk goes on below the block the indexes cover.
    fn by_indexes(
        &self,
        selection: &mut crate::state::kept::Selection,
        stats: &mut Option<&mut Reads>,
    ) -> Result<ControlFlow<Option<HeldFile>, u32>, StoreError> {
        let (block, boundary, blocks_per_file) = (self.block, self.boundary, self.blocks_per_file);
        let (first, place) =
            match find_index_place(self.indexes, &self.point, block, boundary, blocks_per_file) {
                ControlFlow::Continue(below) => return Ok(ControlFlow::Continue(below)),
                ControlFlow::Break(None) => return Ok(ControlFlow::Break(None)),
                ControlFlow::Break(Some(found)) => found,
            };
        let (at, index, chosen) =
            self.held_place(selection, first / blocks_per_file, &place, stats)?;
        Ok(ControlFlow::Break(Some(HeldFile { at, index, chosen })))
    }

    /// A closed range's Keys hold its versions, so the block's range is read before the row when
    /// no index holds it: a version there at or before the block answers, and a miss leaves the
    /// earlier ranges. A range before it is applied, so its row answers first.
    fn by_closed_range(
        &self,
        selection: &mut crate::state::kept::Selection,
        stats: &mut Option<&mut Reads>,
        below: u32,
    ) -> Result<Continued, StoreError> {
        let range = below / self.blocks_per_file;
        if below != self.block {
            return Ok(ControlFlow::Continue((Some(range), below)));
        }
        if let Some((at, index, chosen)) = self.open_version(selection, range, below, stats)? {
            return Ok(ControlFlow::Break(Some(HeldFile { at, index, chosen })));
        }
        let before = (range * self.blocks_per_file).saturating_sub(1);
        Ok(ControlFlow::Continue((range.checked_sub(1), before)))
    }

    /// The version the flat row names: its own where it is not after the block, else the
    /// greatest range at or before `last` that the key was written in, unless that range holds
    /// only later ones, when the range before it does.
    fn by_flat<'selection>(
        &mut self,
        selection: &'selection mut crate::state::kept::Selection,
        stats: &mut Option<&mut Reads>,
        last: Option<u32>,
        below: u32,
    ) -> Result<Option<Selected<'selection>>, StoreError> {
        let EntryKey { entry, key } = self.point;
        let (block, boundary, blocks_per_file) = (self.block, self.boundary, self.blocks_per_file);
        let Some(row) = selection.flat(self.tables, entry, key, self.admit)? else {
            return Ok(None);
        };
        let held = row.history();
        if held.block <= block {
            // A snapshot at or after a deletion holds the key's absence.
            let written = held.block;
            if row.value().is_none() && boundary.is_some_and(|at| at >= written) {
                return Ok(None);
            }
            return Ok(Some(Selected::Flat { row, written, snapshot: None }));
        }
        let mut range = last.and_then(|last| held.latest(last));
        // Bound: visit strictly earlier written ranges until a version, the snapshot boundary,
        // exhaustion or an error.
        while let Some(at) = range {
            if boundary.is_some_and(|bound| bound / blocks_per_file > at) {
                return Ok(selected_snapshot(selection));
            }
            if let Some((opened, index, chosen)) = self.open_version(selection, at, below, stats)? {
                return Ok(
                    self.materialize(selection, Some(HeldFile { at: opened, index, chosen }))
                );
            }
            if u64::from(at + 1) * u64::from(blocks_per_file) <= u64::from(below) + 1 {
                // reason: a range whose every block is at or before `below` holds the version the
                // row names it for; pruning drops a range's files below its snapshot, which the
                // boundary names.
                if boundary.is_some_and(|bound| bound >= at * blocks_per_file) {
                    return Ok(selected_snapshot(selection));
                }
                return Err(StoreError::MissingVersion { block: at });
            }
            range = at.checked_sub(1).and_then(|before| held.latest(before));
        }
        Ok(selected_snapshot(selection))
    }

    /// The version a key index's `place` names, read through the reader `selection` holds open
    /// for its segment in file range `range`: the file range, the file's position in it and the
    /// version.
    fn held_place(
        &self,
        selection: &mut crate::state::kept::Selection,
        range: u32,
        place: &crate::state::index::KeyLocation,
        stats: &mut Option<&mut Reads>,
    ) -> Result<(usize, usize, file::raw::paged::Selected), StoreError> {
        let (range, files) = selection.files(self.catalogue, self.point.entry, range)?;
        let found = files.binary_search_by_key(&place.segment, |file| file.row().0.1);
        let Ok(file) = found else {
            return Err(StoreError::MissingSegment { block: place.segment });
        };
        let opened = files.get_mut(file).expect("a searched segment is among the files");
        let identity = opened.row().1.record().file;
        let (reader, decoding) = opened.open(self.core)?;
        let chosen = indexed_version(reader, decoding, place, self.block);
        let recorded = counted(stats, &identity, &mem::take(reader.reads_mut()));
        let chosen = chosen?;
        recorded?;
        Ok((range, file, chosen))
    }
}

/// Walks unapplied key indexes downward from `block` for `point`, stopping at `boundary`.
/// Returns `Break(Some((first, place)))` on an index hit, `Break(None)` when block 0 is covered
/// without a hit, or `Continue(below)` to continue below `below`.
fn find_index_place(
    indexes: &crate::state::index::Indexes,
    point: &EntryKey<'_>,
    block: u32,
    boundary: Option<u32>,
    blocks_per_file: u32,
) -> ControlFlow<Option<(u32, crate::state::index::KeyLocation)>, u32> {
    let EntryKey { entry, key } = *point;
    let mut below = block;
    // reason: an index is keyed by its file range's first block, so the ranges from the block's
    // down to the first index's are found by number; a block before the first index has none.
    let lowest = indexes.keys().next().copied();
    let mut next = Some(block / blocks_per_file * blocks_per_file)
        .filter(|first| lowest.is_some_and(|lowest| lowest <= *first));
    // Bound: each step goes back one file range to the lowest index.
    while let Some(first) = next {
        next = first
            .checked_sub(blocks_per_file)
            .filter(|lower| lowest.is_some_and(|lowest| lowest <= *lower));
        let Some(index) = indexes.get(&first) else {
            // reason: a range between two indexes may hold none; the next lower index follows.
            next = indexes.iter().rev().find(|(at, _)| **at < first).map(|(at, _)| *at);
            continue;
        };
        if boundary.is_some_and(|at| index.blocks().1 <= at) {
            break;
        }
        let Some(place) = index.place(entry, key, block) else {
            let Some(before) = first.checked_sub(1) else { return ControlFlow::Break(None) };
            below = before;
            continue;
        };
        return ControlFlow::Break(Some((first, *place)));
    }
    ControlFlow::Continue(below)
}

/// A child entry's prefixed storage key, admitted before it is allocated.
fn child_prefixed(
    child: &[u8],
    admit: &mut shukuzo_core::memory::Charge,
) -> Result<Vec<u8>, StoreError> {
    let prefix = sp_storage::well_known_keys::DEFAULT_CHILD_STORAGE_KEY_PREFIX;
    admit.grow(child.len() + prefix.len())?;
    Ok([prefix, child].concat())
}

/// The flat state of `key` in `entry`, admitting a child entry's prefixed storage key first.
pub(crate) fn flat<T: crate::state::flat::Lookup>(
    tables: &Committed,
    point: &EntryKey<'_>,
    admit: &mut shukuzo_core::memory::Charge,
) -> Result<Option<T>, StoreError> {
    let EntryKey { entry, key } = *point;
    let view = &tables.published.view;
    match StorageEntry::try_from_entry(entry)? {
        StorageEntry::Main => {
            crate::state::flat::find(view.head()?, view.values()?, view.graves()?, &key)
        }
        StorageEntry::Child(child) => {
            let child = child_prefixed(child, admit)?;
            crate::state::flat::find(
                view.child_head()?,
                view.child_values()?,
                view.child_graves()?,
                &(child.as_slice(), key),
            )
        }
    }
}

/// The changes files of `entry` starting in file range `range`, oldest first.
pub(crate) fn sources<'catalogue>(
    catalogue: &'catalogue crate::store::Catalogue,
    entry: &Entry,
    range: u32,
) -> impl DoubleEndedIterator<Item = &'catalogue Arc<crate::pin::RangeFile>> {
    catalogue.sources(entry, range..=range)
}

/// Whether a reader opens for `key` in `region`, which it does not where the region's kept fences
/// place the key on no page; the reads that found the region are then counted.
fn reader_wanted(
    region: &crate::pin::CheckedRegion,
    key: &[u8],
    file: &crate::File,
    reads: &mut file::raw::Reads,
    stats: &mut Option<&mut Reads>,
) -> Result<bool, StoreError> {
    if !region.excludes(key) {
        return Ok(true);
    }
    counted(stats, file, &mem::take(reads))?;
    Ok(false)
}

pub(crate) fn indexed_version(
    reader: &mut file::raw::paged::Pages<'_>,
    decoding: &mut file::raw::paged::Decoding,
    place: &crate::state::index::KeyLocation,
    block: u32,
) -> Result<file::raw::paged::Selected, StoreError> {
    let chosen = match place.array {
        Some(array) => reader.select_array(decoding, array, block)?,
        None => reader.select_at(decoding, place.at, block)?,
    };
    let Some(chosen) = chosen else {
        return Err(StoreError::MissingVersion { block: place.first });
    };
    Ok(chosen)
}

/// Records the counters of a reader a point read used, whose record the reader's own admission
/// admitted.
fn counted(
    stats: &mut Option<&mut Reads>,
    file: &crate::File,
    reads: &file::Reads,
) -> Result<(), StoreError> {
    let Some(stats) = stats else { return Ok(()) };
    let Ok(()) = stats.try_reserve_exact(1) else { return Err(StoreError::OutOfMemory) };
    stats.push(FileReads {
        file: *file,
        bytes: reads.requested_bytes,
        payloads: reads.unit_decodes,
        metadata: 0,
        cached: reads.cache_hits,
    });
    Ok(())
}

/// `key`'s version `value`, a deletion as its tombstone, reported at `written`, admitted before
/// it is copied.
fn flat_row(
    key: &[u8],
    written: u32,
    value: Option<&StorageBytes<&[u8]>>,
    admit: &mut shukuzo_core::memory::Charge,
) -> Result<file::Row, StoreError> {
    let value = value.copied();
    let bytes = file::raw::storage_bytes(key, value.as_ref())?;
    let charged = bytes.checked_add(size_of::<file::Row>()).ok_or(StoreError::SizeOverflow)?;
    admit.grow(charged)?;
    file::raw::storage(key, written, value, bytes)
}

/// Transfers the retained heap capacity of `row` from a temporary reader charge to `admit`.
fn admit_retained(
    row: &file::Row,
    readers: &mut shukuzo_core::memory::Charge,
    admit: &mut shukuzo_core::memory::Charge,
) -> Result<(), StoreError> {
    let retained = file::raw::RowFacts::capacity(row);
    if retained > readers.bytes() {
        readers.grow(retained - readers.bytes())?;
    }
    admit.absorb(readers.split(retained));
    Ok(())
}

enum BranchAnswer {
    Hit(file::Row),
    Deleted,
    Miss,
}

/// Resolves `key` at `block` from the open branch when present, where a deletion is no row.
fn branch_row(
    published: &Committed,
    child: Option<&[u8]>,
    key: &[u8],
    block: u32,
    admit: &mut shukuzo_core::memory::Charge,
) -> Result<BranchAnswer, StoreError> {
    let branch = published.branch_at(block);
    let Some(place) = branch.get(Trie::of(child), key) else { return Ok(BranchAnswer::Miss) };
    let value = crate::generation::value(branch.changes(place), place.item());
    if value.is_none() {
        return Ok(BranchAnswer::Deleted);
    }
    flat_row(key, place.number(), value.as_ref(), admit).map(BranchAnswer::Hit)
}

/// Formats a live flat row at `applied` or its write block depending on `provenance`.
fn live_flat_row(
    found: &crate::state::flat::Found,
    key: &[u8],
    applied: u32,
    provenance: Provenance,
    admit: &mut shukuzo_core::memory::Charge,
) -> Result<Option<file::Row>, StoreError> {
    let Some(value) = found.value() else { return Ok(None) };
    // reason: a value-only read never reads `block`, left at the flat state's applied block; a
    // statement selecting `block` reads the row's write.
    let written = match provenance {
        Provenance::Reported => found.history().block,
        Provenance::Applied => applied,
    };
    flat_row(key, written, Some(&value), admit).map(Some)
}

/// The version of `key` at or before `block` that a reader's held `selection` serves from
/// `published`, read from its file or flat tables.
#[expect(
    clippy::too_many_arguments,
    reason = "one historical point borrows its block facts, import and a reader's held selection"
)]
pub(crate) fn select_files(
    core: &Core,
    _chain: &H256,
    published: &Committed,
    point: &EntryKey<'_>,
    block: u32,
    admit: &mut shukuzo_core::memory::Charge,
    mut stats: Option<&mut Reads>,
    selection: &mut crate::state::kept::Selection,
) -> Result<Option<file::Row>, StoreError> {
    let key = point.key;
    let blocks_per_file = core.chain.blocks_per_file();
    let boundary = selection.boundary();
    let lookup = Lookup {
        core,
        tables: published,
        catalogue: &published.published.catalogue,
        indexes: &published.published.indexes,
        blocks_per_file,
    };
    let selected = select(&lookup, point, block, admit, stats.as_deref_mut(), selection)?;
    // A State can ask below its history start. A captured point was admitted
    // against the held interval before it entered the reader.
    if selected.is_none()
        && boundary.is_none()
        && !crate::state::kept::holding::flat_available(&published.published, block)
    {
        return Err(StoreError::MissingHistory { block });
    }
    match selected {
        Some(Selected::Flat { row, written, snapshot }) => {
            let value = row.value();
            let answer = flat_row(key, snapshot.unwrap_or(written), value.as_ref(), admit)?;
            Ok(Some(if snapshot.is_some() { answer.seed() } else { answer }))
        }
        Some(Selected::Held { opened, written, chosen }) => {
            read_held(core, opened, written, chosen, &KeyAt { key, block }, admit, &mut stats)
        }
        None => Ok(None),
    }
}

/// The kind of file that answers a point read.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Answering {
    /// A snapshot, whose missing key is absence.
    Snapshot,
    /// A changes file that history names.
    Changes,
}

impl Answering {
    /// How a file of `kind` answers a point read.
    const fn of(kind: &Kind) -> Self {
        if matches!(kind, Kind::Storage(Storage::Snapshot(_))) {
            Self::Snapshot
        } else {
            Self::Changes
        }
    }
}

/// Reads the version `chosen` in a file a selection holds, through the reader that file opens.
fn read_held(
    core: &Core,
    opened: &mut crate::state::kept::Opened,
    written: u32,
    chosen: Option<file::raw::paged::Selected>,
    point: &KeyAt<'_>,
    admit: &mut shukuzo_core::memory::Charge,
    stats: &mut Option<&mut Reads>,
) -> Result<Option<file::Row>, StoreError> {
    let ((kind, _), kept) = opened.row();
    let (answering, file) = (Answering::of(kind), kept.record().file);
    // reason: a snapshot's first read opens its reader here, admitting its workspace.
    let (reader, decoding) = opened.open(core)?;
    admit.grow(point.key.len())?;
    let result = read_version(reader, decoding, chosen, answering, written, point, admit);
    let recorded = counted(stats, &file, &mem::take(reader.reads_mut()));
    result.and_then(|row| recorded.map(|()| row))
}

/// The row of `key` at `written` that `reader`, the file `answering` names, holds, admitted
/// before it is read. A changes file that history names holds that version at or before the
/// query; anything else is a disagreement between history and the file, never absence (a
/// snapshot's missing key is absence).
fn read_version(
    reader: &mut file::raw::paged::Pages<'_>,
    decoding: &mut file::raw::paged::Decoding,
    chosen: Option<file::raw::paged::Selected>,
    answering: Answering,
    written: u32,
    point: &KeyAt<'_>,
    admit: &mut shukuzo_core::memory::Charge,
) -> Result<Option<file::Row>, StoreError> {
    let KeyAt { key, block } = *point;
    let found = match chosen {
        Some(chosen) => Some(chosen),
        None => reader.select(decoding, key, block)?,
    };
    let found_block = found.as_ref().map(file::raw::paged::Selected::block);
    if answering == Answering::Changes && found_block != Some(written) {
        return Err(StoreError::RecordMismatch);
    }
    let Some(selected) = found else { return Ok(None) };
    let sum = key.len().checked_add(selected.payload());
    let bytes = sum.ok_or(StoreError::SizeOverflow)?;
    admit.grow(bytes)?;
    let row = reader.row::<file::Row>(decoding, key, &selected, bytes)?;
    Ok(Some(if answering == Answering::Snapshot { row.seed() } else { row }))
}

/// Moves each source's read counters since the last batch into `output`, one row per file.
fn measured<'input, I: IntoIterator<Item = &'input mut Input<'static>>>(
    inputs: I,
    output: &mut Reads,
) {
    for input in inputs {
        match &mut input.source {
            Source::Indexed(indexed) => {
                for FileReads { file, bytes, payloads, metadata, cached } in
                    mem::take(&mut indexed.reads)
                {
                    count(&file, &[bytes, payloads, metadata, cached], output);
                }
                if let Some((_, file, pages)) = &mut indexed.reader {
                    count_taken(file, pages.reads_mut(), output);
                }
            }
            Source::Keys(keys) => count_taken(&keys.identity, keys.pages.reads_mut(), output),
            Source::Flat(_) | Source::Held(_) | Source::Fenced(_) => {}
        }
    }
}

/// The counters a row of [`Reads`] holds beside its file: bytes, payload decodes, metadata
/// decodes and cache hits.
const COUNTERS: usize = 4;

/// Adds `counters`, the bytes, payload decodes, metadata decodes and cache hits, to the row of
/// `file` in `output`.
fn count(file: &crate::File, counters: &[u64; COUNTERS], output: &mut Reads) {
    let &[bytes, payloads, metadata, cached] = counters;
    match output.iter_mut().find(|row| row.file == *file) {
        Some(row) => {
            row.bytes += bytes;
            row.payloads += payloads;
            row.metadata += metadata;
            row.cached += cached;
        }
        None => output.push(FileReads { file: *file, bytes, payloads, metadata, cached }),
    }
}

/// Adds the counters `read` holds to the row of `file` in `output`, leaving `read` empty.
fn count_taken(file: &crate::File, read: &mut file::Reads, output: &mut Reads) {
    let read = mem::take(read);
    count(file, &[read.requested_bytes, read.unit_decodes, 0, read.cache_hits], output);
}

/// The connected block ranges in `blocks` where `key` of `entry` may have been written, derived
/// from one flat lookup (`head` or `graves`), unapplied key indexes, unindexed closed ranges and
/// the open branch.
pub(crate) fn key_write_ranges(
    core: &Core,
    published: &Committed,
    head_number: u32,
    entry: &Entry,
    key: &[u8],
    blocks: &RangeInclusive<u32>,
    admit: &mut shukuzo_core::memory::Charge,
) -> Result<Vec<RangeInclusive<u32>>, StoreError> {
    if blocks.is_empty() {
        return Ok(Vec::new());
    }
    let end = (*blocks.end()).min(head_number);
    if *blocks.start() > end {
        return Ok(Vec::new());
    }
    let clipped = *blocks.start()..=end;
    let facts = &published.published;
    let blocks_per_file = core.chain.blocks_per_file();
    let mut ranges = Ranges { values: Vec::new(), charge: admit.split(0) };
    push_snapshot(facts, entry, &clipped, 0, &mut ranges)?;
    if let Some(first) = facts.complete {
        push_snapshot(facts, entry, &clipped, first, &mut ranges)?;
    }
    if let Some(found) =
        flat::<crate::state::flat::Found>(published, &EntryKey { entry, key }, admit)?
    {
        let history = found.history();
        push_clipped(&mut ranges, history.block..=history.block, &clipped)?;
        for run in history.runs() {
            crate::import::check(admit)?;
            let first_block = (*run.start()).saturating_mul(blocks_per_file);
            let last_block =
                (*run.end()).saturating_add(1).saturating_mul(blocks_per_file).saturating_sub(1);
            push_clipped(&mut ranges, first_block..=last_block, &clipped)?;
        }
    }
    for index in facts.indexes.values() {
        crate::import::check(admit)?;
        let (first_block, last_block) = index.blocks();
        let start = first_block.max(*clipped.start());
        let stop = last_block.min(*clipped.end());
        if start <= stop && index.place(entry, key, stop).is_some() {
            ranges.push(start..=stop)?;
        }
    }
    let first_unapplied = facts.view.applied / blocks_per_file;
    let last_range = *clipped.end() / blocks_per_file;
    if first_unapplied <= last_range {
        for file in facts.catalogue.sources(entry, first_unapplied..=last_range) {
            crate::import::check(admit)?;
            let ((_, from), kept) = file.row();
            let file_end = *kept.record().range.blocks().end();
            if (facts.view.applied == 0 || file_end > facts.view.applied)
                && crate::state::index::covering(&facts.indexes, *from).is_none()
            {
                push_clipped(&mut ranges, kept.record().range.blocks().clone(), &clipped)?;
            }
        }
    }
    let child = StorageEntry::try_from_entry(entry)?.child();
    let branch = published.branch_at(*clipped.end());
    if let Some(place) = branch.get(Trie::of(child), key) {
        let open_start = facts.drained().saturating_add(1).max(*clipped.start());
        let open_end = place.number().min(*clipped.end());
        if open_start <= open_end {
            ranges.push(open_start..=open_end)?;
        }
    }
    admit.absorb(ranges.charge);
    Ok(coalesce_ranges(ranges.values))
}

struct Ranges {
    values: Vec<RangeInclusive<u32>>,
    charge: shukuzo_core::memory::Charge,
}

impl Ranges {
    fn push(&mut self, range: RangeInclusive<u32>) -> Result<(), StoreError> {
        crate::code::history::push(&mut self.values, range, &mut self.charge)
    }
}

fn push_snapshot(
    facts: &Published,
    entry: &Entry,
    clipped: &RangeInclusive<u32>,
    at: u32,
    ranges: &mut Ranges,
) -> Result<(), StoreError> {
    if clipped.contains(&at)
        && facts.catalogue.get(&(Kind::Storage(Storage::Snapshot(entry.clone())), at)).is_some()
    {
        ranges.push(at..=at)?;
    }
    Ok(())
}

fn push_clipped(
    ranges: &mut Ranges,
    candidate: RangeInclusive<u32>,
    clipped: &RangeInclusive<u32>,
) -> Result<(), StoreError> {
    let start = (*candidate.start()).max(*clipped.start());
    let end = (*candidate.end()).min(*clipped.end());
    if start <= end {
        ranges.push(start..=end)?;
    }
    Ok(())
}

fn coalesce_ranges(mut ranges: Vec<RangeInclusive<u32>>) -> Vec<RangeInclusive<u32>> {
    ranges.sort_unstable_by_key(|range| (*range.start(), *range.end()));
    ranges.dedup_by(merge);
    ranges
}

fn merge(next: &mut RangeInclusive<u32>, last: &mut RangeInclusive<u32>) -> bool {
    if *next.start() > last.end().saturating_add(1) {
        return false;
    }
    *last = *last.start()..=(*last.end()).max(*next.end());
    true
}

struct OrderedPair<'key> {
    key: &'key [u8],
    block: u32,
    slot: usize,
    seed: Seed,
}

enum FlatCache {
    Unloaded,
    Absent,
    Found(Box<crate::state::flat::Found>),
}

/// A pair whose batch ended before it was read.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Decode, Encode)]
pub struct Unread;

/// The row of one pair, with `None` for an absent or deleted value.
pub type Answer = Result<Option<file::Row>, Unread>;

/// The bytes of the rows a batch has read, and how many of them end it.
struct Filled {
    bytes: usize,
    end: usize,
}

impl Filled {
    const fn full(&self) -> bool {
        self.bytes >= self.end
    }

    fn add(&mut self, row: &file::Row) {
        self.bytes += file::raw::RowFacts::capacity(row);
    }

    fn remove(&mut self, row: &file::Row) {
        self.bytes -= file::raw::RowFacts::capacity(row);
    }
}

struct PairBatch<'batch> {
    catalogue: &'batch crate::store::Catalogue,
    entry: &'batch Entry,
    child: Option<&'batch [u8]>,
    chain: H256,
    blocks_per_file: u32,
    provenance: Provenance,
    resolved: Vec<Answer>,
    filled: Filled,
    stats: Reads,
    segments: BTreeMap<u32, Vec<SegmentWork<'batch>>>,
    ranges: BTreeMap<u32, Vec<RangeWork<'batch>>>,
    snapshots: BTreeMap<u32, Vec<SnapshotWork<'batch>>>,
}

struct RangeTarget {
    last: Option<u32>,
    below: u32,
    boundary: Option<u32>,
    snapshot: Option<u32>,
}

struct SegmentWork<'key> {
    slot: usize,
    key: &'key [u8],
    block: u32,
    boundary: Option<u32>,
    snapshot: Option<u32>,
    place: crate::state::index::KeyLocation,
}

struct RangeWork<'key> {
    slot: usize,
    key: &'key [u8],
    block: u32,
    below: u32,
    boundary: Option<u32>,
    snapshot: Option<u32>,
    after_flat: bool,
    history_ranges: Vec<u8>,
    best: Option<(u32, file::Row, shukuzo_core::memory::Charge)>,
    unread: bool,
}

impl<'key> RangeWork<'key> {
    fn from_pair(
        pair: &OrderedPair<'key>,
        below: u32,
        boundary: Option<u32>,
        snapshot: Option<u32>,
        history_ranges: Option<&[u8]>,
    ) -> Self {
        Self {
            slot: pair.slot,
            key: pair.key,
            block: pair.block,
            below,
            boundary,
            snapshot,
            after_flat: history_ranges.is_some(),
            history_ranges: match history_ranges {
                Some(ranges) => Vec::from(ranges),
                None => Vec::new(),
            },
            best: None,
            unread: false,
        }
    }

    /// Whether a file of `blocks` may hold a later version than the one found.
    fn wants(&self, blocks: &RangeInclusive<u32>) -> bool {
        !self.unread
            && *blocks.start() <= self.below
            && self.best.as_ref().is_none_or(|(best, _, _)| blocks.end() > best)
    }
}

struct SnapshotWork<'key> {
    slot: usize,
    key: &'key [u8],
    block: u32,
}

fn push_bucket<V>(map: &mut BTreeMap<u32, Vec<V>>, key: u32, value: V) {
    match map.entry(key) {
        std::collections::btree_map::Entry::Vacant(slot) => {
            let _ = slot.insert(vec![value]);
        }
        std::collections::btree_map::Entry::Occupied(mut slot) => slot.get_mut().push(value),
    }
}

fn scan_range_items(
    reader: &mut file::raw::paged::Pages<'_>,
    decoding: &mut file::raw::paged::Decoding,
    region: &crate::pin::CheckedRegion,
    blocks: &RangeInclusive<u32>,
    items: &mut [RangeWork<'_>],
    readers: &mut shukuzo_core::memory::Charge,
    filled: &mut Filled,
) -> Result<(), StoreError> {
    for item in items {
        item.unread |= item.best.is_none() && filled.full();
        if !item.wants(blocks) || region.excludes(item.key) {
            continue;
        }
        let Some(chosen) = reader.select(decoding, item.key, item.below)? else { continue };
        let written = chosen.block();
        if item.best.as_ref().is_some_and(|(best, _, _)| written <= *best) {
            continue;
        }
        let point = KeyAt { key: item.key, block: item.below };
        if let Some(row) = read_version(
            reader,
            decoding,
            Some(chosen),
            Answering::Changes,
            written,
            &point,
            readers,
        )? {
            let mut held = readers.split(0);
            admit_retained(&row, readers, &mut held)?;
            filled.add(&row);
            if let Some((_, older, _)) = item.best.replace((written, row, held)) {
                filled.remove(&older);
            }
        }
    }
    Ok(())
}

impl<'batch> PairBatch<'batch> {
    fn new(
        core: &Core,
        catalogue: &'batch crate::store::Catalogue,
        entry: &'batch Entry,
        child: Option<&'batch [u8]>,
        provenance: Provenance,
        max_bytes: usize,
    ) -> Self {
        Self {
            catalogue,
            entry,
            child,
            chain: core.chain.genesis_hash(),
            blocks_per_file: core.chain.blocks_per_file(),
            provenance,
            resolved: Vec::new(),
            filled: Filled { bytes: 0, end: max_bytes },
            stats: Reads::new(),
            segments: BTreeMap::new(),
            ranges: BTreeMap::new(),
            snapshots: BTreeMap::new(),
        }
    }

    fn resolve(
        &mut self,
        published: &Committed,
        admit: &mut shukuzo_core::memory::Charge,
        scratch: &mut shukuzo_core::memory::Charge,
    ) -> Result<(), StoreError> {
        self.resolve_segments(admit)?;
        self.resolve_ranges(published, admit, scratch)?;
        self.resolve_snapshots(admit)
    }

    fn load_flat<'loaded>(
        &self,
        published: &Committed,
        key: &[u8],
        cache: &'loaded mut FlatCache,
        scratch: &mut shukuzo_core::memory::Charge,
    ) -> Result<Option<&'loaded crate::state::flat::Found>, StoreError> {
        if matches!(cache, FlatCache::Unloaded) {
            let point = EntryKey { entry: self.entry, key };
            *cache = match flat::<crate::state::flat::Found>(published, &point, scratch)? {
                Some(found) => FlatCache::Found(Box::new(found)),
                None => FlatCache::Absent,
            };
        }
        Ok(match &*cache {
            FlatCache::Found(found) => Some(found.as_ref()),
            FlatCache::Unloaded | FlatCache::Absent => None,
        })
    }

    fn classify(
        &mut self,
        published: &Committed,
        pair: &OrderedPair<'batch>,
        flat_cache: &mut FlatCache,
        admit: &mut shukuzo_core::memory::Charge,
        scratch: &mut shukuzo_core::memory::Charge,
    ) -> Result<(), StoreError> {
        let OrderedPair { key, block, slot, seed } = *pair;
        if self.leaves([slot]) {
            return Ok(());
        }
        match branch_row(published, self.child, key, block, admit)? {
            BranchAnswer::Hit(row) => {
                self.store(slot, row);
                return Ok(());
            }
            BranchAnswer::Deleted => return Ok(()),
            BranchAnswer::Miss => {}
        }
        let facts = &published.published;
        if crate::state::kept::holding::flat_available(facts, block)
            && !crate::state::index::holds(&facts.indexes, self.entry, key, block)
        {
            if let Some(found) = self.load_flat(published, key, flat_cache, scratch)?
                && let Some(row) =
                    live_flat_row(found, key, facts.view.applied, self.provenance, admit)?
            {
                self.store(slot, row);
            }
            return Ok(());
        }
        let (boundary, snapshot_file) = seed.source(facts, self.catalogue, self.entry);
        let snapshot = snapshot_file.map(|file| file.key.1);
        if boundary.is_some_and(|at| at >= block) {
            self.queue_snapshot(snapshot, slot, key, block);
            return Ok(());
        }
        let point = EntryKey { entry: self.entry, key };
        let below =
            match find_index_place(&facts.indexes, &point, block, boundary, self.blocks_per_file) {
                ControlFlow::Break(Some((_, place))) => {
                    push_bucket(
                        &mut self.segments,
                        place.segment,
                        SegmentWork { slot, key, block, boundary, snapshot, place },
                    );
                    return Ok(());
                }
                ControlFlow::Break(None) => {
                    self.queue_snapshot(snapshot, slot, key, block);
                    return Ok(());
                }
                ControlFlow::Continue(below) => below,
            };
        let range = below / self.blocks_per_file;
        if below == block && sources(self.catalogue, self.entry, range).next().is_some() {
            let work = RangeWork::from_pair(pair, below, boundary, snapshot, None);
            push_bucket(&mut self.ranges, range, work);
            return Ok(());
        }
        let (last, before) = if below == block {
            (range.checked_sub(1), (range * self.blocks_per_file).saturating_sub(1))
        } else {
            (Some(range), below)
        };
        let found = self.load_flat(published, key, flat_cache, scratch)?;
        let Some(found) = found else { return Ok(()) };
        let target = RangeTarget { last, below: before, boundary, snapshot };
        self.queue_from_flat(found, pair, &target, admit, scratch)
    }

    fn queue_from_flat(
        &mut self,
        found: &crate::state::flat::Found,
        pair: &OrderedPair<'batch>,
        target: &RangeTarget,
        admit: &mut shukuzo_core::memory::Charge,
        scratch: &mut shukuzo_core::memory::Charge,
    ) -> Result<(), StoreError> {
        let OrderedPair { key, block, slot, seed: _ } = *pair;
        let RangeTarget { last, below, boundary, snapshot } = *target;
        let history = found.history();
        let value = found.value();
        if history.block <= block {
            if value.is_none() {
                return Ok(());
            }
            let seeded = snapshot.filter(|at| *at >= history.block);
            let row = flat_row(key, seeded.unwrap_or(history.block), value.as_ref(), admit)?;
            self.store(slot, if seeded.is_some() { row.seed() } else { row });
            return Ok(());
        }
        let range = last.and_then(|last| history.latest(last));
        if let Some(range) = range
            && boundary.is_none_or(|bound| bound / self.blocks_per_file <= range)
        {
            scratch.grow(history.ranges.len())?;
            let work = RangeWork::from_pair(pair, below, boundary, snapshot, Some(history.ranges));
            push_bucket(&mut self.ranges, range, work);
        } else {
            self.queue_snapshot(snapshot, slot, key, block);
        }
        Ok(())
    }

    fn resolve_segments(
        &mut self,
        admit: &mut shukuzo_core::memory::Charge,
    ) -> Result<(), StoreError> {
        let segments = mem::take(&mut self.segments);
        for (segment, items) in segments {
            crate::import::check(admit)?;
            if self.leaves(items.iter().map(|item| item.slot)) {
                continue;
            }
            let key_id = (Kind::Storage(Storage::Changes(self.entry.clone())), segment);
            let Some(((kind, _), kept)) = self.catalogue.row(&key_id) else {
                return Err(StoreError::MissingSegment { block: segment });
            };
            let pin = kept.held(&self.chain, kind);
            let (region, opening) = pin.region()?;
            let bytes = pin.region_bytes(&region)?;
            let retained = bytes.checked_add(READ_ROW_BYTES).ok_or(StoreError::SizeOverflow)?;
            let mut readers = admit.split(0);
            readers.grow(retained)?;
            let mut reader = pin.into_region(&region, opening, bytes)?;
            let mut decoding = file::raw::paged::Decoding::default();
            let result =
                self.read_segment_items(&mut reader, &mut decoding, items, &mut readers, admit);
            let recorded = self.record_reader_reads(&kept.record().file, reader.reads());
            result?;
            recorded?;
        }
        Ok(())
    }

    fn read_segment_items(
        &mut self,
        reader: &mut file::raw::paged::Pages<'_>,
        decoding: &mut file::raw::paged::Decoding,
        items: Vec<SegmentWork<'batch>>,
        readers: &mut shukuzo_core::memory::Charge,
        admit: &mut shukuzo_core::memory::Charge,
    ) -> Result<(), StoreError> {
        for item in items {
            if self.leaves([item.slot]) {
                continue;
            }
            let chosen = indexed_version(reader, decoding, &item.place, item.block)?;
            let written = chosen.block();
            if item.boundary.is_some_and(|bound| written <= bound) {
                self.queue_snapshot(item.snapshot, item.slot, item.key, item.block);
                continue;
            }
            let point = KeyAt { key: item.key, block: item.block };
            let row = read_version(
                reader,
                decoding,
                Some(chosen),
                Answering::Changes,
                written,
                &point,
                readers,
            )?;
            if let Some(row) = row
                && file::storage(row.payload())?.is_some()
            {
                admit_retained(&row, readers, admit)?;
                self.store(item.slot, row);
            }
        }
        Ok(())
    }

    fn resolve_ranges(
        &mut self,
        published: &Committed,
        admit: &mut shukuzo_core::memory::Charge,
        scratch: &mut shukuzo_core::memory::Charge,
    ) -> Result<(), StoreError> {
        let mut fallback_flat: BTreeMap<&'batch [u8], Option<crate::state::flat::Found>> =
            BTreeMap::new();
        // Bound: each pass pops the highest pending file range and only requeues strictly lower ranges.
        while let Some((range, mut items)) = self.ranges.pop_last() {
            crate::import::check(admit)?;
            if self.leaves(items.iter().map(|item| item.slot)) {
                continue;
            }
            self.scan_range(range, &mut items, admit, scratch)?;
            for item in items {
                self.settle_range(published, &mut fallback_flat, item, range, admit, scratch)?;
            }
        }
        Ok(())
    }

    fn scan_range(
        &mut self,
        range: u32,
        items: &mut [RangeWork<'batch>],
        admit: &mut shukuzo_core::memory::Charge,
        scratch: &mut shukuzo_core::memory::Charge,
    ) -> Result<(), StoreError> {
        for file in sources(self.catalogue, self.entry, range).rev() {
            crate::import::check(admit)?;
            let ((kind, from), kept) = file.row();
            let blocks = *from..=*kept.record().range.blocks().end();
            if !items.iter().any(|item| item.wants(&blocks)) {
                continue;
            }
            let found;
            let (region, opening) = match file.region() {
                Some(region) => (&**region, file::raw::Reads::default()),
                None => {
                    found = file.find(&self.chain)?;
                    (&*found.0, found.1)
                }
            };
            if !items.iter().any(|item| item.wants(&blocks) && !region.excludes(item.key)) {
                if opening.requested_bytes > 0 || opening.unit_decodes > 0 || opening.cache_hits > 0
                {
                    self.merge_reads(&kept.record().file, &opening, scratch)?;
                }
                continue;
            }
            let pin = kept.held(&self.chain, kind);
            let bytes = pin.region_bytes(region)?;
            let retained = bytes.checked_add(READ_ROW_BYTES).ok_or(StoreError::SizeOverflow)?;
            let mut readers = admit.split(0);
            readers.grow(retained)?;
            let mut reader = pin.into_region(region, opening, bytes)?;
            let mut decoding = file::raw::paged::Decoding::default();
            let result = scan_range_items(
                &mut reader,
                &mut decoding,
                region,
                &blocks,
                items,
                &mut readers,
                &mut self.filled,
            );
            let recorded = self.record_reader_reads(&kept.record().file, reader.reads());
            result?;
            recorded?;
        }
        Ok(())
    }

    fn settle_range(
        &mut self,
        published: &Committed,
        fallback_flat: &mut BTreeMap<&'batch [u8], Option<crate::state::flat::Found>>,
        mut item: RangeWork<'batch>,
        range: u32,
        admit: &mut shukuzo_core::memory::Charge,
        scratch: &mut shukuzo_core::memory::Charge,
    ) -> Result<(), StoreError> {
        if let Some((written, row, held)) = item.best.take() {
            self.filled.remove(&row);
            if item.boundary.is_some_and(|bound| written <= bound) {
                self.queue_snapshot(item.snapshot, item.slot, item.key, item.block);
            } else if file::storage(row.payload())?.is_some() {
                admit.absorb(held);
                self.store(item.slot, row);
            }
            return Ok(());
        }
        if item.unread {
            *self.answer(item.slot) = Err(Unread);
            return Ok(());
        }
        if self.leaves([item.slot]) {
            return Ok(());
        }
        if !item.after_flat {
            if !fallback_flat.contains_key(item.key) {
                let point = EntryKey { entry: self.entry, key: item.key };
                let loaded = flat::<crate::state::flat::Found>(published, &point, scratch)?;
                let _ = fallback_flat.insert(item.key, loaded);
            }
            let Some(found) = fallback_flat
                .get(item.key)
                .expect("the fallback flat entry was just loaded")
                .as_ref()
            else {
                return Ok(());
            };
            let pair = OrderedPair {
                key: item.key,
                block: item.block,
                slot: item.slot,
                seed: Seed::Unbounded,
            };
            let before = (range * self.blocks_per_file).saturating_sub(1);
            let target = RangeTarget {
                last: range.checked_sub(1),
                below: before,
                boundary: item.boundary,
                snapshot: item.snapshot,
            };
            return self.queue_from_flat(found, &pair, &target, admit, scratch);
        }
        if u64::from(range + 1) * u64::from(self.blocks_per_file) <= u64::from(item.below) + 1 {
            if item.boundary.is_some_and(|bound| bound >= range * self.blocks_per_file) {
                self.queue_snapshot(item.snapshot, item.slot, item.key, item.block);
                return Ok(());
            }
            return Err(StoreError::MissingVersion { block: range });
        }
        let history =
            crate::state::flat::History { block: 0, ranges: item.history_ranges.as_slice() };
        let previous = range.checked_sub(1).and_then(|before| history.latest(before));
        if let Some(earlier) = previous
            && item.boundary.is_none_or(|bound| bound / self.blocks_per_file <= earlier)
        {
            push_bucket(&mut self.ranges, earlier, item);
        } else {
            self.queue_snapshot(item.snapshot, item.slot, item.key, item.block);
        }
        Ok(())
    }

    fn resolve_snapshots(
        &mut self,
        admit: &mut shukuzo_core::memory::Charge,
    ) -> Result<(), StoreError> {
        let snapshots = mem::take(&mut self.snapshots);
        for (snap_block, items) in snapshots {
            crate::import::check(admit)?;
            if self.leaves(items.iter().map(|item| item.slot)) {
                continue;
            }
            let Catalogued { key: (kind, _), held } =
                crate::import::history::exact_snapshot(self.catalogue, self.entry, snap_block)
                    .expect("the selected snapshot belongs to this publication");
            let pin = held.held(&self.chain, kind);
            let (region, opening) = pin.region()?;
            let bytes = pin.region_bytes(&region)?;
            let retained = bytes.checked_add(READ_ROW_BYTES).ok_or(StoreError::SizeOverflow)?;
            let mut readers = admit.split(0);
            readers.grow(retained)?;
            let mut reader = pin.into_region(&region, opening, bytes)?;
            let mut decoding = file::raw::paged::Decoding::default();
            let result = self.read_snapshot_items(
                &mut reader,
                &mut decoding,
                &region,
                snap_block,
                items,
                &mut readers,
                admit,
            );
            let recorded = self.record_reader_reads(&held.record().file, reader.reads());
            result?;
            recorded?;
        }
        Ok(())
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "snapshot pass borrows the open reader, region, pending items and accounting"
    )]
    fn read_snapshot_items(
        &mut self,
        reader: &mut file::raw::paged::Pages<'_>,
        decoding: &mut file::raw::paged::Decoding,
        region: &crate::pin::CheckedRegion,
        snap_block: u32,
        items: Vec<SnapshotWork<'batch>>,
        readers: &mut shukuzo_core::memory::Charge,
        admit: &mut shukuzo_core::memory::Charge,
    ) -> Result<(), StoreError> {
        for item in items {
            if region.excludes(item.key) || self.leaves([item.slot]) {
                continue;
            }
            let point = KeyAt { key: item.key, block: item.block };
            let row = read_version(
                reader,
                decoding,
                None,
                Answering::Snapshot,
                snap_block,
                &point,
                readers,
            )?;
            if let Some(row) = row
                && file::storage(row.payload())?.is_some()
            {
                admit_retained(&row, readers, admit)?;
                self.store(item.slot, row);
            }
        }
        Ok(())
    }

    fn queue_snapshot(
        &mut self,
        snapshot: Option<u32>,
        slot: usize,
        key: &'batch [u8],
        block: u32,
    ) {
        if let Some(snap) = snapshot {
            push_bucket(&mut self.snapshots, snap, SnapshotWork { slot, key, block });
        }
    }

    fn store(&mut self, slot: usize, row: file::Row) {
        self.filled.add(&row);
        *self.answer(slot) = Ok(Some(row));
    }

    fn answer(&mut self, slot: usize) -> &mut Answer {
        self.resolved.get_mut(slot).expect("every pair slot is within resolved")
    }

    /// Leaves the pairs of `slots` unread when the batch is full.
    fn leaves<Slots: IntoIterator<Item = usize>>(&mut self, slots: Slots) -> bool {
        let full = self.filled.full();
        if full {
            for slot in slots {
                *self.answer(slot) = Err(Unread);
            }
        }
        full
    }

    fn record_reader_reads(
        &mut self,
        file: &crate::File,
        reads: &file::Reads,
    ) -> Result<(), StoreError> {
        if !self.stats.iter().any(|existing| existing.file == *file) {
            let Ok(()) = self.stats.try_reserve_exact(1) else {
                return Err(StoreError::OutOfMemory);
            };
        }
        count(
            file,
            &[reads.requested_bytes, reads.unit_decodes, 0, reads.cache_hits],
            &mut self.stats,
        );
        Ok(())
    }

    fn merge_reads(
        &mut self,
        file: &crate::File,
        reads: &file::Reads,
        scratch: &mut shukuzo_core::memory::Charge,
    ) -> Result<(), StoreError> {
        if !self.stats.iter().any(|existing| existing.file == *file) {
            scratch.reserve(&mut self.stats, 1)?;
        }
        count(
            file,
            &[reads.requested_bytes, reads.unit_decodes, 0, reads.cache_hits],
            &mut self.stats,
        );
        Ok(())
    }
}

/// Reads the `(key, block)` pairs of `entry` in this publication until their rows take
/// `max_bytes`, looking up each distinct key's flat row once and opening at most one file reader
/// at a time across the batch. At least one pair is read.
pub(crate) fn pairs(
    core: &Core,
    published: &Committed,
    entry: &Entry,
    pairs: &[(Option<&[u8]>, u32)],
    provenance: Provenance,
    max_bytes: usize,
    admit: &mut shukuzo_core::memory::Charge,
) -> Result<(Vec<Answer>, Reads), StoreError> {
    if pairs.is_empty() {
        return Ok((Vec::new(), Vec::new()));
    }
    let child = StorageEntry::try_from_entry(entry)?.child();
    let facts = &published.published;
    let mut batch = PairBatch::new(core, &facts.catalogue, entry, child, provenance, max_bytes);
    admit.reserve(&mut batch.resolved, pairs.len())?;
    batch.resolved.resize_with(pairs.len(), || Ok(None));
    let mut ordered: Vec<OrderedPair<'_>> = Vec::new();
    let mut scratch = admit.split(0);
    scratch.reserve(&mut ordered, pairs.len())?;
    for (slot, &(key, block)) in pairs.iter().enumerate() {
        crate::import::check_batch(admit, slot)?;
        if let Some(key) = key {
            let seed = Seed::state(facts, entry, block, provenance);
            ordered.push(OrderedPair { key, block, slot, seed });
        }
    }
    ordered.sort_unstable_by(|left, right| {
        left.key.cmp(right.key).then_with(|| left.block.cmp(&right.block))
    });
    let mut position = 0;
    for group in ordered.chunk_by(|left, right| left.key == right.key) {
        let mut flat_cache = FlatCache::Unloaded;
        for pair in group {
            crate::import::check_batch(admit, position)?;
            position += 1;
            batch.classify(published, pair, &mut flat_cache, admit, &mut scratch)?;
        }
    }
    batch.resolve(published, admit, &mut scratch)?;
    Ok((batch.resolved, batch.stats))
}

/// One pair of `entry` in this publication, with the files its read used.
#[cfg(any(test, feature = "testing"))]
pub(crate) fn one(
    core: &Core,
    published: &Committed,
    entry: &Entry,
    key: &[u8],
    block: u32,
    provenance: Provenance,
    admit: &mut shukuzo_core::memory::Charge,
) -> (Result<Option<file::Row>, StoreError>, Reads) {
    match pairs(core, published, entry, &[(Some(key), block)], provenance, usize::MAX, admit) {
        Ok((mut rows, reads)) => {
            let row = rows.pop().expect("one pair has one answer");
            admit.shrink(rows.capacity() * size_of::<Answer>());
            (Ok(row.expect("a batch without an end reads every pair")), reads)
        }
        Err(error) => (Err(error), Vec::new()),
    }
}

/// Constructs a [`Rows`] stream directly from a pinned publication without capturing history.
#[expect(
    clippy::too_many_arguments,
    reason = "constructor accepts the pinned publication, bounds, provenance and memory charge"
)]
pub(crate) fn as_of_rows(
    core: Arc<Core>,
    published: Arc<Committed>,
    entry: Entry,
    block: u32,
    prefixes: Arc<[Vec<u8>]>,
    after: Option<&[u8]>,
    max_rows: usize,
    max_bytes: usize,
    provenance: Provenance,
    admit: shukuzo_core::memory::Charge,
) -> Result<Rows<file::Row>, StoreError> {
    if max_rows == 0 || max_bytes == 0 {
        return Err(StoreError::InvalidRange);
    }
    let _ = StorageEntry::try_from_entry(&entry)?;
    let foreign = matches!(&entry, Entry::Main(wanted)
        if !prefixes.iter().all(|prefix| prefix.starts_with(wanted.bytes())));
    let ordered = prefixes
        .array_windows()
        .all(|[before, prefix]| before < prefix && !prefix.starts_with(before));
    if foreign || !ordered {
        return Err(StoreError::InvalidPrefix);
    }
    let hold = crate::store::Hold::Read(core.lease(block));
    let limit = Limit { rows: max_rows, bytes: max_bytes };
    let chain = core.chain.genesis_hash();
    let publication = Arc::new(crate::state::kept::Publication::new(&core, published));
    let mut rows = Rows::new(
        core,
        &chain,
        Request { entry, block, prefixes, limit, provenance, admit },
        hold,
        publication,
    );
    if let Some(key) = after {
        rows.seek(&Bound::Excluded(key), &Bound::Unbounded)?;
    }
    Ok(rows)
}

#[cfg(test)]
pub(crate) mod tests {
    /// One pair of the current publication under `hold`, with the files its read used.
    pub(crate) fn exact(
        core: &Arc<Core>,
        entry: &Entry,
        key: &[u8],
        block: u32,
        hold: &crate::store::Hold,
        provenance: Provenance,
        admit: &mut shukuzo_core::memory::Charge,
    ) -> (Result<Option<file::Row>, StoreError>, Reads) {
        let published = core.published.load_full();
        if let Err(error) = hold.check(&published.published, block) {
            return (Err(error), Vec::new());
        }
        one(core, &published, entry, key, block, provenance, admit)
    }

    /// The block deleting `key`, where its last change in `blocks` is a deletion.
    pub(crate) fn deleted(
        core: &Arc<Core>,
        entry: &Entry,
        key: &[u8],
        blocks: RangeInclusive<u32>,
    ) -> Option<u32> {
        let hold = crate::store::Hold::Work(core.lease(*blocks.start()));
        let mut changes = crate::import::cursor::Rows::try_new(
            core.published.load_full(),
            &core.chain.genesis_hash(),
            Storage::Changes(entry.clone()),
            blocks,
            hold,
        )
        .unwrap();
        let mut last = None;
        while let Some(page) = changes
            .read_with(&mut shukuzo_core::memory::Charge::default(), &|_| Ok(()), None)
            .unwrap()
        {
            last = page.into_iter().rfind(|row| row.key() == key).or(last);
        }
        let last = last?;
        file::storage(last.payload()).unwrap().is_none().then_some(last.block)
    }

    use core::sync::atomic::{AtomicBool, Ordering};
    use std::collections::BTreeSet;

    use super::*;
    use crate::limits;

    /// The first batch of `Rows` for `request`, at its block over the store's current publication.
    pub(crate) fn read(store: &crate::Store, request: Request) -> Batch<file::Row> {
        let hold = crate::store::Hold::Work(store.core().lease(request.block));
        let publication = Arc::new(crate::state::kept::Publication::current(store.core()));
        let chain = store.chain().genesis_hash();
        Rows::<file::Row>::new(Arc::clone(store.core()), &chain, request, hold, publication).next()
    }

    /// Commits the flat rows `write` holds to the state database and gives `published` its view.
    fn commit_rows(store: &crate::Store, write: redb::WriteTransaction, published: &mut Published) {
        crate::sync::commit(write, &store.core().state_writes).unwrap();
        published.view = Arc::new(crate::store::view::View::try_new(&store.core().state).unwrap());
    }

    fn commit_files(store: &crate::Store, write: redb::WriteTransaction, published: Published) {
        {
            let mut files = crate::store::tests::advance(&write, crate::store::FILES).unwrap();
            files.retain(|_, _| false).unwrap();
            for (key, record) in published.catalogue.iter() {
                let _ = files.insert(key, record.record()).unwrap();
            }
        }
        store.commit_flushed(write, published).unwrap();
    }

    #[test]
    fn upper_bound_excludes_flat_and_generation_payload_allocation() {
        let directory = shukuzo_test_utils::directory::scratch();
        let store = crate::store::tests::open(
            directory.path(),
            &[shukuzo_test_support::spec::small_genesis()],
        );
        let keys = [0, 1, 2, 3].map(|suffix| [&[7; 32][..], &[suffix]].concat());
        let large = vec![3; 1 << 20];
        crate::store::tests::stated(&store, |write| {
            let mut table =
                crate::state::flat::Trie::open(write, &crate::state::flat::MAIN).unwrap();
            for (index, key) in keys.iter().enumerate().take(3) {
                let small = [index as u8];
                let value =
                    StorageBytes::inline(if index == 2 { large.as_slice() } else { &small });
                crate::state::flat::tests::set(
                    &mut table,
                    &key.as_slice(),
                    Some(value),
                    crate::state::flat::History::at(1),
                );
            }
        });
        let write = store.core().db.begin_write().unwrap();
        let _ = write.open_table(crate::store::RESUME).unwrap().insert(0, (1, [1; 32])).unwrap();
        write.commit().unwrap();
        let generation = crate::generation::Generation::new(Arc::new(event_listener::Event::new()));
        let changes = [Arc::new(
            crate::changes::Changes::try_new(
                1,
                sp_storage::StateVersion::V1,
                vec![(keys[1].clone(), Some(vec![9])), (keys[3].clone(), Some(large))],
                Vec::new(),
                &[],
            )
            .unwrap(),
        )];
        generation.append(&changes).unwrap();
        let mut published = store.core().facts();
        published.committed = Some(crate::store::CommittedHead::new(1, &H256([1; 32])));
        published.held =
            crate::state::held::tests::undrained(0, published.committed.as_ref(), &changes);
        published.generations =
            Arc::new(vec![crate::store::LiveGeneration { ordinal: 0, blocks: 1..=1, generation }]);
        store.core().install(store.core().opened(published).unwrap());
        for inclusive in [false, true] {
            let admit = crate::tests::observed_charge(|bytes| {
                assert!(bytes < 128 << 10, "excluded payload must not be copied");
                true
            });
            let mut rows = Rows::<file::Row>::new(
                Arc::clone(store.core()),
                &store.chain().genesis_hash(),
                Request {
                    entry: Entry::Main(Entry::of(&keys[0]).into_owned()),
                    block: 1,
                    prefixes: Arc::from([vec![7; 32]]),
                    limit: Limit { rows: 2048, bytes: 1 << 20 },
                    provenance: Provenance::Applied,
                    admit,
                },
                crate::store::Hold::Work(store.core().lease(1)),
                Arc::new(crate::state::kept::Publication::current(store.core())),
            );
            rows.seek(
                &Bound::Included(&keys[0]),
                &if inclusive { Bound::Included(&keys[1]) } else { Bound::Excluded(&keys[2]) },
            )
            .unwrap();
            assert!(rows.seek(&Bound::Unbounded, &Bound::Included(&keys[1])).is_err());
            let selected = rows.flat_map(|(rows, _)| rows.unwrap()).collect::<Vec<_>>();
            assert_eq!(
                selected.iter().map(file::raw::Row::key).collect::<Vec<_>>(),
                vec![keys[0].as_slice(), keys[1].as_slice()]
            );
            assert_eq!(
                file::storage(selected[0].payload()).unwrap(),
                Some(StorageBytes::inline(&[0][..]))
            );
            assert_eq!(
                file::storage(selected[1].payload()).unwrap(),
                Some(StorageBytes::inline(&[9][..]))
            );
        }
        for (from, to) in [
            (Bound::Included(keys[2].as_slice()), Bound::Included(keys[1].as_slice())),
            (Bound::Excluded(keys[1].as_slice()), Bound::Excluded(keys[1].as_slice())),
            (Bound::Included(keys[1].as_slice()), Bound::Excluded(keys[1].as_slice())),
            (Bound::Excluded(keys[1].as_slice()), Bound::Included(keys[1].as_slice())),
            (Bound::Unbounded, Bound::Excluded(&[][..])),
        ] {
            let mut rows = Rows::<file::Row>::new(
                Arc::clone(store.core()),
                &store.chain().genesis_hash(),
                Request {
                    entry: Entry::Main(Entry::of(&keys[0]).into_owned()),
                    block: 1,
                    prefixes: Arc::from([vec![7; 32]]),
                    limit: Limit { rows: 2048, bytes: 1 << 20 },
                    provenance: Provenance::Applied,
                    admit: shukuzo_core::memory::Charge::default(),
                },
                crate::store::Hold::Work(store.core().lease(1)),
                Arc::new(crate::state::kept::Publication::current(store.core())),
            );
            rows.seek(&from, &to).unwrap();
            assert!(rows.next().is_none());
        }
        let mut rows = Rows::<file::Row>::new(
            Arc::clone(store.core()),
            &store.chain().genesis_hash(),
            Request {
                entry: Entry::Main(Entry::of(&keys[0]).into_owned()),
                block: 1,
                prefixes: Arc::from([vec![7; 32]]),
                limit: Limit { rows: 2048, bytes: 1 << 20 },
                provenance: Provenance::Applied,
                admit: shukuzo_core::memory::Charge::default(),
            },
            crate::store::Hold::Work(store.core().lease(1)),
            Arc::new(crate::state::kept::Publication::current(store.core())),
        );
        rows.seek(&Bound::Unbounded, &Bound::Excluded(&keys[2])).unwrap();
        assert!(rows.seek(&Bound::Unbounded, &Bound::Excluded(&keys[2])).is_err());
    }

    /// A key a scan read and its value, none where it was removed.
    type Scanned = (Vec<u8>, Option<Vec<u8>>);

    /// The keys and values a flat scan of `entry` under `prefix` reads at block 1, where `held`
    /// was written over the flat rows `flat` sets.
    fn flat_scan(
        flat: impl FnOnce(&redb::WriteTransaction),
        held: crate::changes::Changes,
        entry: Entry,
        prefix: &[u8],
    ) -> Result<Vec<Scanned>, StoreError> {
        let directory = shukuzo_test_utils::directory::scratch();
        let store = crate::store::tests::open(
            directory.path(),
            &[shukuzo_test_support::spec::small_genesis()],
        );
        crate::store::tests::stated(&store, flat);
        let write = store.core().db.begin_write().unwrap();
        let _ = write.open_table(crate::store::RESUME).unwrap().insert(0, (1, [1; 32])).unwrap();
        write.commit().unwrap();
        let generation = crate::generation::Generation::new(Arc::new(event_listener::Event::new()));
        let changes = [Arc::new(held)];
        generation.append(&changes).unwrap();
        let mut published = store.core().facts();
        published.committed = Some(crate::store::CommittedHead::new(1, &H256([1; 32])));
        published.held =
            crate::state::held::tests::undrained(0, published.committed.as_ref(), &changes);
        published.generations =
            Arc::new(vec![crate::store::LiveGeneration { ordinal: 0, blocks: 1..=1, generation }]);
        store.core().install(store.core().opened(published).unwrap());
        let rows = Rows::<file::Row>::new(
            Arc::clone(store.core()),
            &store.chain().genesis_hash(),
            Request {
                entry,
                block: 1,
                prefixes: Arc::from([prefix.to_vec()]),
                limit: Limit { rows: 2048, bytes: 1 << 20 },
                provenance: Provenance::Applied,
                admit: shukuzo_core::memory::Charge::default(),
            },
            crate::store::Hold::Work(store.core().lease(1)),
            Arc::new(crate::state::kept::Publication::current(store.core())),
        );
        let mut read = Vec::new();
        for (batch, _) in rows {
            for row in batch? {
                let value = file::storage(row.payload()).unwrap();
                read.push((row.key().to_vec(), value.map(|value| value.bytes.to_vec())));
            }
        }
        Ok(read)
    }

    /// A flat scan reads its long values from a `values` walk stepped beside its heads: the rows
    /// of keys that lost the merge to a held write or removal are stepped over, and a long value
    /// whose row is gone is missing, whether a later row or none follows it, never skipped.
    #[test]
    fn flat_long_values_walk_beside_their_heads() {
        let keys = (0..8_u8).map(|suffix| [&[7; 32][..], &[suffix]].concat()).collect::<Vec<_>>();
        // reason: even keys hold values longer than a head row holds, odd keys short ones.
        let flat = |index: u8| {
            vec![index; if index.is_multiple_of(2) { crate::state::flat::BOUND + 8 } else { 1 }]
        };
        let held = || {
            crate::changes::Changes::try_new(
                1,
                sp_storage::StateVersion::V1,
                vec![
                    (keys[2].clone(), Some(vec![9])),
                    (keys[4].clone(), None),
                    (keys[5].clone(), Some(vec![5; crate::state::flat::BOUND + 8])),
                ],
                Vec::new(),
                &[],
            )
            .unwrap()
        };
        let expected = [
            (0, Some(flat(0))),
            (1, Some(flat(1))),
            (2, Some(vec![9])),
            (3, Some(flat(3))),
            (4, None),
            (5, Some(vec![5; crate::state::flat::BOUND + 8])),
            (6, Some(flat(6))),
            (7, Some(flat(7))),
        ]
        .map(|(index, value)| (keys[index].clone(), value));
        for missing in [None, Some(2), Some(4), Some(0), Some(6)] {
            let result = flat_scan(
                |write| {
                    {
                        let mut table =
                            crate::state::flat::Trie::open(write, &crate::state::flat::MAIN)
                                .unwrap();
                        for (index, key) in (0..8_u8).zip(&keys) {
                            crate::state::flat::tests::set(
                                &mut table,
                                &key.as_slice(),
                                Some(StorageBytes::inline(flat(index).as_slice())),
                                crate::state::flat::History::at(1),
                            );
                        }
                    }
                    if let Some(index) = missing {
                        let mut values = write.open_table(crate::state::flat::MAIN.values).unwrap();
                        assert!(values.remove(keys[index].as_slice()).unwrap().is_some());
                    }
                },
                held(),
                Entry::Main(Entry::of(&keys[0]).into_owned()),
                &[7; 32],
            );
            match missing {
                None | Some(2 | 4) => assert_eq!(result.unwrap(), expected, "{missing:?}"),
                Some(_) => {
                    assert!(matches!(result, Err(StoreError::MissingRecord)), "{result:?}");
                }
            }
        }
    }

    /// A child trie's `values` walk ends at the next child's rows: a long value whose row is gone
    /// is missing though a later child holds the same key.
    #[test]
    fn child_long_values_end_at_the_next_child() {
        let keys = [0, 1, 2].map(|suffix| [&[7; 32][..], &[suffix]].concat());
        let long = |index: u8| vec![index; crate::state::flat::BOUND + 8];
        let name = |child: &[u8]| {
            [sp_storage::well_known_keys::DEFAULT_CHILD_STORAGE_KEY_PREFIX, child].concat()
        };
        let (child, later) = (name(b"child"), name(b"child2"));
        for missing in [false, true] {
            let result = flat_scan(
                |write| {
                    {
                        let mut table =
                            crate::state::flat::Trie::open(write, &crate::state::flat::CHILDREN)
                                .unwrap();
                        for (trie, key, value) in [
                            (&child, &keys[0], long(0)),
                            (&child, &keys[1], long(1)),
                            (&child, &keys[2], vec![2]),
                            (&later, &keys[1], long(11)),
                        ] {
                            crate::state::flat::tests::set(
                                &mut table,
                                &(trie.as_slice(), key.as_slice()),
                                Some(StorageBytes::inline(value.as_slice())),
                                crate::state::flat::History::at(1),
                            );
                        }
                    }
                    if missing {
                        let mut values =
                            write.open_table(crate::state::flat::CHILDREN.values).unwrap();
                        let removed = values.remove((child.as_slice(), keys[1].as_slice()));
                        assert!(removed.unwrap().is_some());
                    }
                },
                crate::changes::Changes::try_new(
                    1,
                    sp_storage::StateVersion::V1,
                    Vec::new(),
                    Vec::new(),
                    &[],
                )
                .unwrap(),
                Entry::Child(b"child".to_vec().into()),
                &[7; 32],
            );
            if missing {
                assert!(matches!(result, Err(StoreError::MissingRecord)), "{result:?}");
            } else {
                assert_eq!(
                    result.unwrap(),
                    [(0, Some(long(0))), (1, Some(long(1))), (2, Some(vec![2]))]
                        .map(|(index, value)| (keys[index].clone(), value))
                );
            }
        }
    }

    #[test]
    fn historical_points_share_their_read_transaction() {
        let directory = shukuzo_test_utils::directory::scratch();
        let store = crate::store::tests::open(
            directory.path(),
            &[shukuzo_test_support::spec::small_genesis()],
        );
        let keys = [0, 1, 2, 3].map(|suffix| [&[7; 32][..], &[suffix]].concat());
        let lengths = [0, 64, 4096, 65536];
        let values = lengths.map(|length| vec![9; length]);
        let entry = Entry::Main(Entry::of(&keys[0]).into_owned());
        let kind = Kind::Storage(Storage::Snapshot(entry.clone()));
        let range = file::Range::Snapshot(1);
        let rows: Vec<_> = keys
            .iter()
            .zip(&values)
            .map(|(key, value)| {
                file::raw::storage(key, 1, Some(StorageBytes::inline(value)), 1 << 20).unwrap()
            })
            .collect();
        let mut output = tempfile::NamedTempFile::new_in(&store.core().shared.directory).unwrap();
        let claim =
            crate::tests::write_file(output.as_file_mut(), (&store, &kind, &range), &rows, 8 << 20)
                .unwrap();
        let _ = output.persist(store.core().shared.directory.join(claim.file.name())).unwrap();
        let mut published = store.core().facts();
        published.held = crate::state::held::tests::over(2);
        published
            .insert(
                store.core(),
                &(kind, 1),
                &file::Record {
                    file: claim.file,
                    range,
                    crc: claim.footer_crc,
                    writes: file::LogicalWrites::default(),
                },
            )
            .unwrap();
        commit_files(&store, store.core().db.begin_write().unwrap(), published);
        let mut observations = Vec::new();
        for (index, key) in keys.iter().enumerate() {
            for present in [true, false] {
                let missing = [key.as_slice(), &[128]].concat();
                let key = if present { key.as_slice() } else { missing.as_slice() };
                let point = || {
                    exact(
                        store.core(),
                        &entry,
                        key,
                        1,
                        &crate::store::Hold::Work(store.core().lease(1)),
                        Provenance::Applied,
                        &mut shukuzo_core::memory::Charge::default(),
                    )
                    .0
                    .unwrap()
                };
                let kept = |publication: &crate::state::kept::Publication| {
                    crate::state::kept::value(
                        publication,
                        &store.chain().genesis_hash(),
                        1,
                        &crate::state::kept::Target { child: None, key },
                        &mut shukuzo_core::memory::Charge::default(),
                        &mut |value| {
                            Ok(value.map(|StorageBytes { hashed, bytes: value }| StorageBytes {
                                hashed,
                                bytes: value.into_owned(),
                            }))
                        },
                    )
                    .unwrap()
                };
                // Both readers are warm before either counter starts.
                drop(point());
                drop(kept(&crate::state::kept::Publication::current(store.core())));
                let (reference, _) = crate::tests::allocated(point);
                let reference_allocations = crate::tests::calls();
                // The first read owns its selection; later reads allocate only their returned
                // value. The history reader also returns per-file counters.
                let publication = crate::state::kept::Publication::current(store.core());
                let (observed, _) = crate::tests::allocated(|| kept(&publication));
                let first_allocations = crate::tests::calls();
                let (held, _) = crate::tests::allocated(|| kept(&publication));
                let held_allocations = crate::tests::calls();
                let observed_allocations = first_allocations - 1;
                let expected = if present {
                    Some(StorageBytes::inline(values[index].as_slice()))
                } else {
                    None
                };
                let reference =
                    reference.as_ref().and_then(|row| file::storage(row.payload()).unwrap());
                let correct = reference == expected
                    && [&observed, &held]
                        .into_iter()
                        .all(|answer| answer.as_ref().map(StorageBytes::as_slice) == expected);
                println!(
                    "point transaction matrix: bytes={} present={present} expected_allocations={reference_allocations} observed_allocations={observed_allocations} held_allocations={held_allocations} correct={correct}",
                    lengths[index]
                );
                observations.push(
                    correct
                        && observed_allocations <= reference_allocations
                        && held_allocations == usize::from(present),
                );
            }
        }
        assert!(
            observations.into_iter().all(|qualified| qualified),
            "historical points must allocate no more than the one-transaction reader and reuse their selection"
        );
    }

    #[test]
    fn exact_points_keep_versions_and_one_decode() {
        let base = 8_867_840;
        {
            let directory = shukuzo_test_utils::directory::scratch();
            let store = crate::store::tests::open(
                directory.path(),
                &[shukuzo_test_support::spec::small_genesis()],
            );
            let keys = [0, 1, 2, 3, 4].map(|suffix| [&[7; 32][..], &[suffix]].concat());
            let entry = Entry::Main(Entry::of(&keys[0]).into_owned());
            let mut published = store.core().facts();
            let publish = |kind: Kind,
                           from,
                           range: file::Range,
                           rows: &[file::Row],
                           published: &mut Published| {
                let mut output =
                    tempfile::NamedTempFile::new_in(&store.core().shared.directory).unwrap();
                let claim = crate::tests::write_file(
                    output.as_file_mut(),
                    (&store, &kind, &range),
                    rows,
                    8 << 20,
                )
                .unwrap();
                let _ =
                    output.persist(store.core().shared.directory.join(claim.file.name())).unwrap();
                published
                    .insert(
                        store.core(),
                        &(kind, from),
                        &file::Record {
                            file: claim.file,
                            range,
                            crc: claim.footer_crc,
                            writes: file::LogicalWrites::default(),
                        },
                    )
                    .unwrap();
                claim.file
            };
            let snapshot_rows: Vec<_> = keys[1..4]
                .iter()
                .map(|key| {
                    file::raw::storage(key, base + 1, Some(StorageBytes::inline(b"base")), 1024)
                        .unwrap()
                })
                .collect();
            let snapshot = publish(
                Kind::Storage(Storage::Snapshot(entry.clone())),
                base + 1,
                file::Range::Snapshot(base + 1),
                &snapshot_rows,
                &mut published,
            );
            let versions = [
                (0, base + 2, Some(b"anchor".as_slice())),
                (2, base + 3, Some(b"older".as_slice())),
                (2, base + 4, Some(b"new".as_slice())),
                (3, base + 3, None),
            ];
            let changed_rows: Vec<_> = versions
                .iter()
                .map(|(key, block, value)| {
                    let value = value.map(StorageBytes::inline);
                    file::raw::storage(&keys[*key], *block, value, 1024).unwrap()
                })
                .collect();
            let changed = publish(
                Kind::Storage(Storage::Changes(entry.clone())),
                base + 2,
                file::Range::Changes(base + 2..=base + 4),
                &changed_rows,
                &mut published,
            );
            let write = store.core().state.begin_write().unwrap();
            crate::close::tests::drained_rows(
                &store,
                &write,
                &published,
                &Storage::Snapshot(entry.clone()),
                base + 1,
            )
            .unwrap();
            crate::close::tests::drained_rows(
                &store,
                &write,
                &published,
                &Storage::Changes(entry.clone()),
                base + 2,
            )
            .unwrap();
            commit_rows(&store, write, &mut published);
            commit_files(&store, store.core().db.begin_write().unwrap(), published);
            for block in base + 1..=base + 4 {
                for (key, wanted) in keys.iter().enumerate().skip(1) {
                    for repeated in [false, true] {
                        let mut admit = shukuzo_core::memory::Charge::default();
                        if !repeated {
                            store.core().shared.cache.clear();
                        }

                        let (row, reads) = exact(
                            store.core(),
                            &entry,
                            wanted,
                            block,
                            &crate::store::Hold::Work(store.core().lease(block)),
                            Provenance::Reported,
                            &mut admit,
                        );
                        let row = row.unwrap();
                        let expected = match (key, block - base) {
                            (4, _) => None,
                            (2, 4) => Some((base + 4, Some(b"new".as_slice()))),
                            (2, 3) => Some((base + 3, Some(b"older".as_slice()))),
                            (3, 3..) => Some((base + 3, None)),
                            _ => Some((base + 1, Some(b"base".as_slice()))),
                        };
                        let value = row.as_ref().map(|row| {
                            let value = file::storage(row.payload()).unwrap();
                            (row.block, value.map(|value| value.bytes))
                        });
                        let deletion = || {
                            let changes = base + 2..=block.max(base + 2);
                            deleted(store.core(), &entry, wanted, changes).map(|at| (at, None))
                        };
                        assert_eq!(value.or_else(deletion), expected, "{block}, {key}");
                        if let Some(row) = &row {
                            assert_eq!(row.key(), wanted);
                        }
                        let sources: BTreeSet<_> = reads
                            .iter()
                            .map(|read| (read.file.hash(), read.file.bytes()))
                            .collect();
                        assert_eq!(sources.len(), reads.len(), "each point selects one file");
                        assert!(sources.is_subset(&BTreeSet::from(
                            [snapshot, changed].map(|file| (file.hash(), file.bytes()))
                        )));
                        // The snapshot at its own block reads its page; a later block reads the
                        // changes file's page holding the key, which holds the version or, missing
                        // it, leaves the row, and a row written after the block leaves the
                        // snapshot's page. The absent key follows both files' last keys and has
                        // no row, so it reads none.
                        let pages = match (key, block - base) {
                            (4, _) => 0,
                            (_, 1) => 1,
                            (2 | 3, 2) => 2,
                            (1, _) | (2 | 3, 3..) => 1,
                            _ => unreachable!("keys 1 to 4 at blocks 1 to 4 after the base"),
                        };
                        assert_eq!(
                            (
                                reads.iter().map(|read| read.payloads).sum::<u64>(),
                                reads.iter().map(|read| read.cached).sum::<u64>(),
                            ),
                            if !repeated { (pages, 0) } else { (0, pages) },
                            "{block}, {key}: pages decoded cold and then taken from the cache"
                        );
                    }
                }
            }
        }
    }

    const BLOCKS_PER_FILE: u32 = 32;

    /// A row naming a range whose files the catalogue no longer holds is refused as a backend error.
    #[test]
    fn missing_range_file_is_refused() {
        let base = 8_867_840;
        let next = base + BLOCKS_PER_FILE;
        let directory = shukuzo_test_utils::directory::scratch();
        let store = crate::store::tests::open(
            directory.path(),
            &[shukuzo_test_support::spec::small_genesis()],
        );
        let key = [5; 33];
        let entry = Entry::Main(Entry::of(&key).into_owned());
        let kind = Kind::Storage(Storage::Changes(entry.clone()));
        let mut published = store.core().facts();
        for (from, written, value) in
            [(base + 2, base + 3, b"older"), (next + 2, next + 3, b"newer")]
        {
            let range = file::Range::Changes(from..=from + 2);
            let rows =
                [file::raw::storage(&key, written, Some(StorageBytes::inline(value)), 1024)
                    .unwrap()];
            let mut output =
                tempfile::NamedTempFile::new_in(&store.core().shared.directory).unwrap();
            let claim = crate::tests::write_file(
                output.as_file_mut(),
                (&store, &kind, &range),
                &rows,
                8 << 20,
            )
            .unwrap();
            let _ = output.persist(store.core().shared.directory.join(claim.file.name())).unwrap();
            published
                .insert(
                    store.core(),
                    &(kind.clone(), from),
                    &file::Record {
                        file: claim.file,
                        range,
                        crc: claim.footer_crc,
                        writes: file::LogicalWrites::default(),
                    },
                )
                .unwrap();
        }
        let write = store.core().state.begin_write().unwrap();
        for from in [base + 2, next + 2] {
            crate::close::tests::drained_rows(
                &store,
                &write,
                &published,
                &Storage::Changes(entry.clone()),
                from,
            )
            .unwrap();
        }
        commit_rows(&store, write, &mut published);
        published.remove(&(kind, base + 2));
        commit_files(&store, store.core().db.begin_write().unwrap(), published);

        let (row, _) = exact(
            store.core(),
            &entry,
            &key,
            next + 2,
            &crate::store::Hold::Work(store.core().lease(next + 2)),
            Provenance::Reported,
            &mut shukuzo_core::memory::Charge::default(),
        );
        assert!(matches!(&row, Err(error) if error.kind() == crate::ErrorKind::Backend), "{row:?}");
    }

    #[test]
    fn missing_native_point_source_is_damage() {
        let directory = shukuzo_test_utils::directory::scratch();
        let store = crate::store::tests::open(
            directory.path(),
            &[shukuzo_test_support::spec::small_genesis()],
        );
        let entry = Entry::Main(Entry::of(b"key").into_owned());
        let file = crate::File::import(&mut &b"unopened catalogue source"[..]).unwrap();
        let mut published = store.core().facts();
        published
            .insert(
                store.core(),
                &(Kind::Storage(Storage::Snapshot(entry.clone())), 1),
                &file::Record {
                    file,
                    range: file::Range::Snapshot(1),
                    crc: 0,
                    writes: file::LogicalWrites::default(),
                },
            )
            .unwrap();
        store.core().install(store.core().opened(published).unwrap());

        let (row, _) = exact(
            store.core(),
            &entry,
            b"key",
            1,
            &crate::store::Hold::Work(store.core().lease(1)),
            Provenance::Reported,
            &mut shukuzo_core::memory::Charge::default(),
        );
        assert_eq!(row.unwrap_err().kind(), crate::ErrorKind::Damaged);
        assert!(!store.core().shared.directory.join(file.name()).exists());
    }

    /// A full fan-in read fits within one shared decoding buffer across one or multiple batches
    /// and returns every admitted byte when the cursor drops.
    #[test]
    fn paged_batches_admit_one_decoding_and_release_on_drop() {
        let last = u32::try_from(crate::close::SNAPSHOT_FILES).unwrap();
        let directory = shukuzo_test_utils::directory::scratch();
        let store = crate::store::tests::open(
            directory.path(),
            &[shukuzo_test_support::spec::small_genesis()],
        );
        let prefix = vec![5; 32];
        let entry = Entry::Main(Entry::of(&prefix).into_owned());
        let mut latest = BTreeMap::new();
        let mut published = store.core().facts();
        for block in 1..=last {
            let (storage, range) = match block {
                1 => (Storage::Snapshot(entry.clone()), file::Range::Snapshot(1)),
                _ => (Storage::Changes(entry.clone()), file::Range::Changes(block..=block)),
            };
            let kind = Kind::Storage(storage);
            let rows = (0..256_u32)
                .filter(|index| block == 1 || index % (last - 1) == block - 2)
                .map(|index| {
                    let key = [prefix.as_slice(), &index.to_be_bytes()].concat();
                    let value = [block.to_be_bytes().as_slice(), &[3; 60]].concat();
                    let row = file::raw::storage(
                        &key,
                        block,
                        Some(StorageBytes::inline(value.as_slice())),
                        1024,
                    )
                    .unwrap();
                    let _ = latest.insert(key, row.clone());
                    row
                })
                .collect::<Vec<_>>();
            let mut output =
                tempfile::NamedTempFile::new_in(&store.core().shared.directory).unwrap();
            let claim = crate::tests::write_file(
                output.as_file_mut(),
                (&store, &kind, &range),
                &rows,
                8 << 20,
            )
            .unwrap();
            let _ = output.persist(store.core().shared.directory.join(claim.file.name())).unwrap();
            let record = file::Record {
                file: claim.file,
                range,
                crc: claim.footer_crc,
                writes: file::LogicalWrites::default(),
            };
            published.insert(store.core(), &(kind, block), &record).unwrap();
        }
        store.core().install(store.core().opened(published).unwrap());
        let expected: Vec<_> = latest.into_values().collect();
        let chain = store.chain().genesis_hash();
        let committed = store.core().published.load_full();
        let (mut held, mut decoding) = (0, 0);
        for block in 1..=last {
            let kind = Kind::Storage(match block {
                1 => Storage::Snapshot(entry.clone()),
                _ => Storage::Changes(entry.clone()),
            });
            let (_, kept) = committed.published.catalogue.row(&(kind.clone(), block)).unwrap();
            let pin = kept.held(&chain, &kind);
            let (region, _) = pin.region().unwrap();
            let reader = pin.held_bytes(&region).unwrap();
            held += reader;
            decoding = core::cmp::max(decoding, pin.region_bytes(&region).unwrap() - reader);
        }
        drop(committed);
        let batch_bytes = 512 << 10;
        for row_limit in [1_024, 128, 73] {
            let budget = Arc::new(
                shukuzo_core::memory::Budget::try_new(held + decoding + batch_bytes).unwrap(),
            );
            let mut cursor = Rows::<file::Row>::new(
                Arc::clone(store.core()),
                &chain,
                Request {
                    entry: entry.clone(),
                    block: last,
                    prefixes: Arc::from([prefix.clone()]),
                    limit: Limit { rows: row_limit, bytes: batch_bytes },
                    provenance: Provenance::Reported,
                    admit: budget.charge(0).unwrap(),
                },
                crate::store::Hold::Work(store.core().lease(last)),
                Arc::new(crate::state::kept::Publication::current(store.core())),
            );
            let mut actual = Vec::new();
            for (batch, _) in cursor.by_ref() {
                actual.extend(batch.unwrap());
            }
            assert_eq!(actual, expected);
            assert!(budget.remaining() < budget.limit());
            drop(cursor);
            assert_eq!(budget.remaining(), budget.limit());
        }
    }

    #[test]
    fn growing_batches_merge_interleaved_sources_as_a_model_map() {
        let directory = shukuzo_test_utils::directory::scratch();
        let store = crate::Store::open(
            directory.path(),
            crate::chain::tests::chain(&[shukuzo_test_support::spec::small_genesis()]),
            None,
            crate::Resources {
                hasher: crate::SeedableRandomState::fixed(),
                effects: crate::sync::testing::observed,
                budgets: crate::Budgets { cache_bytes: 0 },
            },
            None,
            &crate::testing::RANDOMNESS,
        )
        .unwrap();
        let prefix = vec![9; 32];
        let entry = Entry::Main(Entry::of(&prefix).into_owned());
        let last = 4_u32;
        let mut written = Vec::new();
        let mut published = store.core().facts();
        for block in 1..=last {
            let (kind, range) = if block == 1 {
                (Kind::Storage(Storage::Snapshot(entry.clone())), file::Range::Snapshot(1))
            } else {
                (
                    Kind::Storage(Storage::Changes(entry.clone())),
                    file::Range::Changes(block..=block),
                )
            };
            let value = block.to_be_bytes();
            let rows = (0..600_u16)
                .filter(|index| block == 1 || (u32::from(*index) * (block + 3)) % 7 < 3)
                .map(|index| {
                    let key = [prefix.as_slice(), &index.to_be_bytes()].concat();
                    let present = block == 1 || (u32::from(index) + block) % 5 != 0;
                    file::raw::storage(
                        &key,
                        block,
                        if present { Some(StorageBytes::inline(&value[..])) } else { None },
                        1024,
                    )
                    .unwrap()
                })
                .collect::<Vec<_>>();
            written.extend_from_slice(&rows);
            let mut output =
                tempfile::NamedTempFile::new_in(&store.core().shared.directory).unwrap();
            let claim = crate::tests::write_file(
                output.as_file_mut(),
                (&store, &kind, &range),
                &rows,
                8 << 20,
            )
            .unwrap();
            let _ = output.persist(store.core().shared.directory.join(claim.file.name())).unwrap();
            published
                .insert(
                    store.core(),
                    &(kind, block),
                    &file::Record {
                        file: claim.file,
                        range,
                        crc: claim.footer_crc,
                        writes: file::LogicalWrites::default(),
                    },
                )
                .unwrap();
        }
        store.core().install(store.core().opened(published).unwrap());
        let limit = Limit { rows: 128, bytes: 32 << 10 };
        for (at, start) in (1..=last).flat_map(|at| [(at, false), (at, true)]) {
            let mut model = BTreeMap::new();
            for row in written.iter().filter(|row| row.block <= at) {
                let _ = model.insert(row.key().to_vec(), row.clone());
            }
            let expected = model.into_values().collect::<Vec<_>>();
            let admit = shukuzo_core::memory::Charge::default();
            let mut cursor = Rows::<file::Row>::new(
                Arc::clone(store.core()),
                &store.chain().genesis_hash(),
                Request {
                    entry: entry.clone(),
                    block: at,
                    prefixes: Arc::from([prefix.clone()]),
                    limit,
                    provenance: Provenance::Reported,
                    admit,
                },
                crate::store::Hold::Work(store.core().lease(at)),
                Arc::new(crate::state::kept::Publication::current(store.core())),
            )
            .growing(1);
            let wanted = if start {
                cursor.seek(&Bound::Excluded(expected[77].key()), &Bound::Unbounded).unwrap();
                &expected[78..]
            } else {
                expected.as_slice()
            };
            let mut merged = Vec::new();
            let mut sizes = Vec::new();
            for (rows, _) in cursor {
                let rows = rows.unwrap();
                sizes.push(rows.len());
                merged.extend(rows);
            }
            assert_eq!(
                merged, wanted,
                "at block {at}, the merge returns each key's newest row, a deletion included, once"
            );
            let grown =
                sizes.iter().take_while(|size| **size < limit.rows).copied().collect::<Vec<_>>();
            assert_eq!(
                grown,
                [1, 2, 4, 8, 16, 32, 64],
                "batches double from one row to the row limit"
            );
        }
        // A State's one-row batches, which resume their kept sources, admit the workspace they
        // hold, not one more bound each.
        let admit = shukuzo_core::memory::Charge::default();
        let mut cursor = Rows::<file::Row>::new(
            Arc::clone(store.core()),
            &store.chain().genesis_hash(),
            Request {
                entry: entry.clone(),
                block: last,
                prefixes: Arc::from([prefix.clone()]),
                limit: Limit { rows: 1, bytes: 32 << 10 },
                provenance: Provenance::Reported,
                admit,
            },
            crate::store::Hold::Work(store.core().lease(last)),
            Arc::new(crate::state::kept::Publication::current(store.core())),
        );
        let mut admitted = Vec::new();
        while let Some((rows, _)) = cursor.next() {
            assert!(rows.unwrap().len() <= 1);
            admitted.push(cursor.reserved);
        }
        let key = written[0].key().len();
        assert!(
            admitted[admitted.len() - 1] - admitted[2] <= 4 * key,
            "{} one-row batches grew the admitted workspace from {} to {}",
            admitted.len(),
            admitted[2],
            admitted[admitted.len() - 1]
        );
    }

    const BOUND: usize = 100_003;

    /// A Keys source copies the cursor's lower bound only after its admission accepts it: a
    /// refused bound allocates no copy.
    #[test]
    fn a_keys_source_refused_its_bound_does_not_copy_it() {
        let directory = shukuzo_test_utils::directory::scratch();
        let store = crate::store::tests::open(
            directory.path(),
            &[shukuzo_test_support::spec::small_genesis()],
        );
        let prefix = vec![7; 32];
        let entry = Entry::Main(Entry::of(&prefix).into_owned());
        let kind = Kind::Storage(Storage::Snapshot(entry.clone()));
        let range = file::Range::Snapshot(1);
        let rows = (0..4_u8)
            .map(|index| {
                let key = [prefix.as_slice(), &[index]].concat();
                file::raw::storage(&key, 1, Some(StorageBytes::inline(b"value")), 1024).unwrap()
            })
            .collect::<Vec<_>>();
        let mut output = tempfile::NamedTempFile::new_in(&store.core().shared.directory).unwrap();
        let claim =
            crate::tests::write_file(output.as_file_mut(), (&store, &kind, &range), &rows, 8 << 20)
                .unwrap();
        let _ = output.persist(store.core().shared.directory.join(claim.file.name())).unwrap();
        let mut published = store.core().facts();
        published
            .insert(
                store.core(),
                &(kind, 1),
                &file::Record {
                    file: claim.file,
                    range,
                    crc: claim.footer_crc,
                    writes: file::LogicalWrites::default(),
                },
            )
            .unwrap();
        store.core().install(store.core().opened(published).unwrap());
        let refuse = Arc::new(AtomicBool::new(false));
        let refused_bound = Arc::new(AtomicBool::new(false));
        let admit = crate::tests::observed_charge({
            let (refuse, refused_bound) = (Arc::clone(&refuse), Arc::clone(&refused_bound));
            move |bytes| {
                if refuse.load(Ordering::SeqCst) && bytes == BOUND {
                    refused_bound.store(true, Ordering::SeqCst);
                    false
                } else {
                    true
                }
            }
        });
        let mut cursor = Rows::<file::Row>::new(
            Arc::clone(store.core()),
            &store.chain().genesis_hash(),
            Request {
                entry,
                block: 1,
                prefixes: Arc::from([prefix.clone()]),
                limit: Limit { rows: 16, bytes: 32 << 10 },
                provenance: Provenance::Applied,
                admit,
            },
            crate::store::Hold::Work(store.core().lease(1)),
            Arc::new(crate::state::kept::Publication::current(store.core())),
        );
        let from = [prefix.as_slice(), &vec![0; BOUND - prefix.len()]].concat();
        cursor.seek(&Bound::Excluded(&from), &Bound::Unbounded).unwrap();
        refuse.store(true, Ordering::SeqCst);
        let (refused, copies) =
            crate::tests::allocations_of(BOUND, || cursor.next().map(|(rows, _)| rows));
        assert!(
            matches!(refused, Some(Err(error)) if error.kind() == crate::ErrorKind::Exhausted)
                && refused_bound.load(Ordering::SeqCst),
            "the read stops at the bound's refusal"
        );
        assert_eq!(copies, 0, "a refused bound is not copied");
    }

    // reason: each key's run header spans several pages, so each head assembles it.
    const KEY: usize = 3 * file::raw::paged::PAGE;

    /// A batch admits the run a Keys source hands out before that source walks its next head, so
    /// a run whose assembled header the admission refuses has no later head built beside it.
    #[test]
    fn a_handed_run_is_admitted_before_its_source_advances() {
        let directory = shukuzo_test_utils::directory::scratch();
        let store = crate::store::tests::open(
            directory.path(),
            &[shukuzo_test_support::spec::small_genesis()],
        );
        let prefix = vec![7; 32];
        let entry = Entry::Main(Entry::of(&prefix).into_owned());
        let kind = Kind::Storage(Storage::Snapshot(entry.clone()));
        let range = file::Range::Snapshot(1);
        let rows = (0..8_u8)
            .map(|index| {
                let key = [prefix.as_slice(), &[index], &vec![index; KEY]].concat();
                file::raw::storage(&key, 1, Some(StorageBytes::inline(b"v")), 2 * key.len())
                    .unwrap()
            })
            .collect::<Vec<_>>();
        let mut output = tempfile::NamedTempFile::new_in(&store.core().shared.directory).unwrap();
        let claim = crate::tests::write_file(
            output.as_file_mut(),
            (&store, &kind, &range),
            &rows,
            64 << 20,
        )
        .unwrap();
        let _ = output.persist(store.core().shared.directory.join(claim.file.name())).unwrap();
        let mut published = store.core().facts();
        published
            .insert(
                store.core(),
                &(kind, 1),
                &file::Record {
                    file: claim.file,
                    range,
                    crc: claim.footer_crc,
                    writes: file::LogicalWrites::default(),
                },
            )
            .unwrap();
        store.core().install(store.core().opened(published).unwrap());
        let refuse = Arc::new(AtomicBool::new(false));
        let admit = crate::tests::observed_charge({
            let refuse = Arc::clone(&refuse);
            move |bytes| !(refuse.load(Ordering::SeqCst) && bytes > KEY)
        });
        let mut cursor = Rows::<file::Row>::new(
            Arc::clone(store.core()),
            &store.chain().genesis_hash(),
            Request {
                entry,
                block: 1,
                prefixes: Arc::from([prefix]),
                limit: Limit { rows: 16, bytes: 64 << 20 },
                provenance: Provenance::Applied,
                admit,
            },
            crate::store::Hold::Work(store.core().lease(1)),
            Arc::new(crate::state::kept::Publication::current(store.core())),
        )
        .growing(1);
        let mut taken = 0;
        for _ in 0..2 {
            let (batch, _) = cursor.handed(None).unwrap();
            taken += batch.unwrap().len();
        }
        assert_eq!(taken, 3);
        refuse.store(true, Ordering::SeqCst);
        let (refused, _) = cursor.handed(None).unwrap();
        assert!(
            matches!(refused, Err(error) if error.kind() == crate::ErrorKind::Exhausted),
            "the third batch's third handed run is refused"
        );
    }

    #[test]
    fn a_cursor_keeps_its_publication_when_the_snapshot_boundary_advances() {
        let directory = shukuzo_test_utils::directory::scratch();
        let store = crate::store::tests::open(
            directory.path(),
            &[shukuzo_test_support::spec::small_genesis()],
        );
        let prefix = vec![7; 32];
        let entry = Entry::Main(Entry::of(&prefix).into_owned());
        let publish =
            |kind: Kind, range: file::Range, rows: &[file::Row], published: &mut Published| {
                let mut output =
                    tempfile::NamedTempFile::new_in(&store.core().shared.directory).unwrap();
                let claim = crate::tests::write_file(
                    output.as_file_mut(),
                    (&store, &kind, &range),
                    rows,
                    8 << 20,
                )
                .unwrap();
                let _ =
                    output.persist(store.core().shared.directory.join(claim.file.name())).unwrap();
                published
                    .insert(
                        store.core(),
                        &(kind, *range.blocks().start()),
                        &file::Record {
                            file: claim.file,
                            range,
                            crc: claim.footer_crc,
                            writes: file::LogicalWrites::default(),
                        },
                    )
                    .unwrap();
                claim.file
            };
        let rows = (0..256_u16)
            .map(|index| {
                let key = [prefix.as_slice(), &index.to_be_bytes()].concat();
                file::raw::storage(
                    &key,
                    if index == 255 { 4 } else { 2 },
                    Some(StorageBytes::inline(b"value")),
                    1024,
                )
                .unwrap()
            })
            .collect::<Vec<_>>();
        let mut published = store.core().facts();
        let _ = publish(
            Kind::Storage(Storage::Snapshot(entry.clone())),
            file::Range::Snapshot(1),
            &[],
            &mut published,
        );
        let changes = Kind::Storage(Storage::Changes(entry.clone()));
        let identity = publish(changes.clone(), file::Range::Changes(2..=4), &rows, &mut published);
        store.core().install(store.core().opened(published).unwrap());
        let admit = shukuzo_core::memory::Charge::default();
        let mut cursor = Rows::<file::Row>::new(
            Arc::clone(store.core()),
            &store.chain().genesis_hash(),
            Request {
                entry: entry.clone(),
                block: 4,
                prefixes: Arc::from([prefix]),
                limit: Limit { rows: 73, bytes: 32 << 10 },
                provenance: Provenance::Reported,
                admit,
            },
            crate::store::Hold::Work(store.core().lease(4)),
            Arc::new(crate::state::kept::Publication::current(store.core())),
        );
        assert_eq!(cursor.next().unwrap().0.unwrap(), rows[..73]);
        let mut published = store.core().facts();
        let _ = publish(
            Kind::Storage(Storage::Snapshot(entry)),
            file::Range::Snapshot(3),
            &[],
            &mut published,
        );
        assert_eq!(published.catalogue.get(&(changes, 2)).unwrap().record().file, identity);
        store.core().install(store.core().opened(published).unwrap());
        let mut actual = Vec::new();
        let mut pages = (0, 0);
        for (rows, reads) in cursor {
            actual.extend(rows.unwrap());
            pages.0 += reads.iter().map(|read| read.payloads).sum::<u64>();
            pages.1 += reads.iter().map(|read| read.cached).sum::<u64>();
        }
        // reason: the cursor reads the publication it was given, which a later snapshot does not
        // change, and resumes the sources the first batch opened on its decoded page.
        assert_eq!(actual, rows[73..]);
        assert_eq!(pages, (0, 0));
    }

    const HISTORY_BLOCKS_PER_FILE: u32 = 64;
    const FIRST_WRITE_BLOCK: u32 = 70;
    const BEFORE_SECOND_BLOCK: u32 = 130;
    const SECOND_WRITE_BLOCK: u32 = 135;
    const HEAD_BLOCK: u32 = 191;
    const TEST_BATCH_BYTES: usize = 1024;

    fn history_fixture()
    -> (crate::store::drain::tests::History, Entry, [Vec<u8>; 3], crate::finality::Finalized) {
        let prefix = frame_decode::storage::encode_storage_key_prefix("Pallet", "Map");
        let keys = [0_u8, 1, 2].map(|id| [prefix.as_slice(), &[id; 8]].concat());
        let [key0, key1, key2] = &keys;
        let mut history = crate::store::drain::tests::History::new(
            HISTORY_BLOCKS_PER_FILE,
            vec![(
                None,
                vec![
                    (key0.clone(), Some(Vec::from(b"v0-seed"))),
                    (key1.clone(), Some(Vec::from(b"v1-seed"))),
                ],
            )],
        );
        for number in HISTORY_BLOCKS_PER_FILE..=HEAD_BLOCK {
            let writes = match number {
                FIRST_WRITE_BLOCK => vec![(key0.clone(), Some(Vec::from(b"v0-70")))],
                SECOND_WRITE_BLOCK => vec![
                    (key0.clone(), Some(Vec::from(b"v0-135"))),
                    (key1.clone(), None),
                    (key2.clone(), Some(Vec::from(b"v2-135"))),
                ],
                _ => Vec::new(),
            };
            let _ = history.commit(writes, Vec::new());
            if (number + 1).is_multiple_of(HISTORY_BLOCKS_PER_FILE) {
                history.store.close_all().unwrap();
            }
        }
        let entry = Entry::Main(Entry::of(&prefix).into_owned());
        let head = history.store.authority_set().head().unwrap().clone();
        (history, entry, keys, head)
    }

    type Model = BTreeMap<Vec<u8>, (u32, Vec<u8>)>;
    type Snapshots = BTreeMap<u32, (Model, Model)>;

    /// Exact point reads, cursors, point_pairs and as_of_rows agree with a ground-truth model map
    /// across open, indexed, closed and reopened states for both main and child entries.
    #[test]
    fn point_reads_cursor_pairs_and_as_of_agree_with_model_across_close_and_reopen() {
        let prefix = [0x42_u8; 32];
        let main_keys: Vec<Vec<u8>> =
            (0..6_u8).map(|id| [prefix.as_slice(), &[id; 8]].concat()).collect();
        let child = sp_storage::ChildInfo::new_default(b"child");
        let child_keys: Vec<Vec<u8>> = (0..4_u8).map(|id| vec![b'c', id]).collect();
        let main_entry = Entry::Main(Entry::of(&prefix).into_owned());
        let child_entry = Entry::Child(child.storage_key().to_vec().into());

        let mut history = crate::store::drain::tests::History::new(
            HISTORY_BLOCKS_PER_FILE,
            vec![
                (
                    None,
                    vec![
                        (main_keys[0].clone(), Some(Vec::from(b"seed-0"))),
                        (main_keys[1].clone(), Some(Vec::from(b"seed-1"))),
                        (main_keys[2].clone(), Some(Vec::from(b"seed-2"))),
                    ],
                ),
                (
                    Some(child.clone()),
                    vec![
                        (child_keys[0].clone(), Some(Vec::from(b"c-seed-0"))),
                        (child_keys[1].clone(), Some(Vec::from(b"c-seed-1"))),
                    ],
                ),
            ],
        );

        let mut main_model: Model = BTreeMap::from([
            (main_keys[0].clone(), (63, b"seed-0".to_vec())),
            (main_keys[1].clone(), (63, b"seed-1".to_vec())),
            (main_keys[2].clone(), (63, b"seed-2".to_vec())),
        ]);
        let mut child_model: Model = BTreeMap::from([
            (child_keys[0].clone(), (63, b"c-seed-0".to_vec())),
            (child_keys[1].clone(), (63, b"c-seed-1".to_vec())),
        ]);
        let mut snapshots: Snapshots = BTreeMap::new();
        let _ = snapshots.insert(63, (main_model.clone(), child_model.clone()));

        let apply = |model: &mut Model, block: u32, writes: &[(Vec<u8>, Option<Vec<u8>>)]| {
            for (key, value) in writes {
                match value {
                    Some(bytes) => {
                        let _ = model.insert(key.clone(), (block, bytes.clone()));
                    }
                    None => {
                        let _ = model.remove(key);
                    }
                }
            }
        };

        let check = |store: &Arc<crate::Store>, blocks: &[u32], snapshots: &Snapshots| {
            let head = store.authority_set().head().unwrap().clone();
            let view = store.read_view();
            let mut admit = shukuzo_core::memory::Charge::default();
            // Every pair's row, over as many batches of `max_bytes` as they take.
            let answered = |entry: &Entry,
                            pairs: &[(Option<&[u8]>, u32)],
                            provenance: Provenance,
                            max_bytes: usize| {
                let mut rows: Vec<Answer> = Vec::new();
                rows.resize_with(pairs.len(), || Err(Unread));
                loop {
                    let mut left: Vec<_> =
                        pairs.iter().zip(&mut rows).filter(|(_, row)| row.is_err()).collect();
                    if left.is_empty() {
                        return rows.into_iter().map(Result::unwrap).collect::<Vec<_>>();
                    }
                    let asked: Vec<_> = left.iter().map(|(pair, _)| **pair).collect();
                    let mut charge = shukuzo_core::memory::Charge::default();
                    let (found, _) = view
                        .point_pairs(&head, entry, &asked, provenance, max_bytes, &mut charge)
                        .unwrap();
                    assert!(found.iter().any(Result::is_ok), "a batch reads a pair");
                    for ((_, row), answer) in left.iter_mut().zip(found) {
                        **row = answer;
                    }
                }
            };
            for &block in blocks {
                let (expected_main, expected_child) = &snapshots[&block];
                for (entry, scan_prefix, keys, model) in [
                    (&main_entry, prefix.as_slice(), &main_keys, expected_main),
                    (&child_entry, [].as_slice(), &child_keys, expected_child),
                ] {
                    for provenance in [Provenance::Applied, Provenance::Reported] {
                        let expected_live: Vec<(Vec<u8>, Vec<u8>)> = model
                            .iter()
                            .map(|(key, (_, value))| (key.clone(), value.clone()))
                            .collect();
                        let mut exact_live = Vec::new();
                        let mut exact_meta = Vec::new();
                        for key in keys {
                            let (row, _) = exact(
                                store.core(),
                                entry,
                                key,
                                block,
                                &crate::store::Hold::Work(store.core().lease(block)),
                                provenance,
                                &mut admit,
                            );
                            if let Some(row) = row.unwrap()
                                && file::storage(row.payload()).unwrap().is_some()
                            {
                                if provenance == Provenance::Reported {
                                    let expected_block = model[key].0;
                                    assert_eq!(
                                        row.block, expected_block,
                                        "exact block {entry:?} at {block}"
                                    );
                                    exact_meta.push((key.clone(), row.block, row.write_block()));
                                }
                                let stored = row.into_stored().unwrap().unwrap();
                                exact_live.push((key.clone(), stored.bytes));
                            }
                        }
                        assert_eq!(
                            exact_live, expected_live,
                            "exact {entry:?} at {block} {provenance:?}"
                        );

                        let pair_reqs: Vec<_> =
                            keys.iter().map(|key| (Some(key.as_slice()), block)).collect();
                        let pair_rows = answered(entry, &pair_reqs, provenance, usize::MAX);
                        let mut pairs_meta = Vec::new();
                        let pairs_live: Vec<(Vec<u8>, Vec<u8>)> = pair_rows
                            .into_iter()
                            .flatten()
                            .filter_map(|row| {
                                if provenance == Provenance::Reported {
                                    let expected_block = model[row.key()].0;
                                    assert_eq!(
                                        row.block, expected_block,
                                        "pairs block {entry:?} at {block}"
                                    );
                                    pairs_meta.push((
                                        row.key().to_vec(),
                                        row.block,
                                        row.write_block(),
                                    ));
                                }
                                let key = row.key().to_vec();
                                file::storage(row.payload())
                                    .unwrap()
                                    .map(|stored| (key, stored.bytes.to_vec()))
                            })
                            .collect();
                        assert_eq!(
                            pairs_live, expected_live,
                            "pairs {entry:?} at {block} {provenance:?}"
                        );
                        if provenance == Provenance::Reported {
                            assert_eq!(pairs_meta, exact_meta, "pairs seed {entry:?} at {block}");
                        }

                        let mut as_of_live = Vec::new();
                        let mut as_of_meta = Vec::new();
                        let stream = view
                            .as_of_rows(
                                &head,
                                entry.clone(),
                                block,
                                Arc::from([scan_prefix.to_vec()]),
                                None,
                                2,
                                TEST_BATCH_BYTES,
                                provenance,
                                shukuzo_core::memory::Charge::default(),
                            )
                            .unwrap();
                        for (batch, _) in stream {
                            for row in batch.unwrap() {
                                if let Some(stored) = file::storage(row.payload()).unwrap() {
                                    as_of_live.push((row.key().to_vec(), stored.bytes.to_vec()));
                                    if provenance == Provenance::Reported {
                                        let expected_block = model[row.key()].0;
                                        assert_eq!(
                                            row.block, expected_block,
                                            "as_of block {entry:?} at {block}"
                                        );
                                        as_of_meta.push((
                                            row.key().to_vec(),
                                            row.block,
                                            row.write_block(),
                                        ));
                                    }
                                }
                            }
                        }
                        assert_eq!(
                            as_of_live, expected_live,
                            "as_of {entry:?} at {block} {provenance:?}"
                        );
                        if provenance == Provenance::Reported {
                            assert_eq!(as_of_meta, exact_meta, "as_of seed {entry:?} at {block}");
                        }

                        let read = |prefixes: &[Vec<u8>], after: Option<&[u8]>| {
                            let rows = view
                                .as_of_rows(
                                    &head,
                                    entry.clone(),
                                    block,
                                    Arc::from(prefixes),
                                    after,
                                    2,
                                    TEST_BATCH_BYTES,
                                    provenance,
                                    shukuzo_core::memory::Charge::default(),
                                )
                                .unwrap();
                            rows.flat_map(|(batch, _)| batch.unwrap())
                                .filter_map(|row| {
                                    let stored = file::storage(row.payload()).unwrap()?;
                                    Some((row.key().to_vec(), stored.bytes.to_vec()))
                                })
                                .collect::<Vec<_>>()
                        };
                        // Every second key, all of them, and a prefix no key starts with.
                        let odd: Vec<_> = keys.iter().skip(1).step_by(2).cloned().collect();
                        let past = [scan_prefix, &[0xFF; 9]].concat();
                        for prefixes in
                            [&odd[..], keys, &[scan_prefix.to_vec()], &[keys[0].clone(), past]]
                        {
                            let named: Vec<_> = expected_live
                                .iter()
                                .filter(|(key, _)| prefixes.iter().any(|at| key.starts_with(at)))
                                .cloned()
                                .collect();
                            assert_eq!(read(prefixes, None), named, "{prefixes:?} at {block}");
                            for (index, (after, _)) in named.iter().enumerate() {
                                assert_eq!(
                                    read(prefixes, Some(after)),
                                    named[index + 1..],
                                    "{prefixes:?} at {block} after {after:?}"
                                );
                            }
                        }
                    }
                }
            }
            // Exercise grouping each key across multiple mixed blocks in a single point_pairs call.
            for (entry, keys, is_main) in
                [(&main_entry, &main_keys, true), (&child_entry, &child_keys, false)]
            {
                let mut mixed_reqs = Vec::new();
                let mut expected_mixed = Vec::new();
                for &block in blocks {
                    let (expected_main, expected_child) = &snapshots[&block];
                    let model = if is_main { expected_main } else { expected_child };
                    for key in keys {
                        mixed_reqs.push((Some(key.as_slice()), block));
                        expected_mixed.push(model.get(key).cloned());
                    }
                }
                for max_bytes in [usize::MAX, 64, 1] {
                    let mixed = answered(entry, &mixed_reqs, Provenance::Reported, max_bytes);
                    let actual_mixed: Vec<Option<(u32, Vec<u8>)>> = mixed
                        .into_iter()
                        .map(|row| {
                            row.map(|row| {
                                let stored = file::storage(row.payload()).unwrap().unwrap();
                                (row.block, stored.bytes.to_vec())
                            })
                        })
                        .collect();
                    assert_eq!(
                        actual_mixed, expected_mixed,
                        "mixed blocks pairs {entry:?} in {max_bytes} bytes"
                    );
                }
            }
        };

        let mut seed = 0x5EED_1234_u64;
        let mut next_u32 = || {
            seed = seed.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1);
            u32::try_from(seed >> 32).unwrap()
        };

        for number in
            HISTORY_BLOCKS_PER_FILE..2 * HISTORY_BLOCKS_PER_FILE + limits::SEGMENT_BLOCKS + 6
        {
            let mut m_writes = Vec::new();
            let mut c_writes = Vec::new();
            if number.is_multiple_of(5) || number == 65 || number == 127 {
                let index = usize::try_from(next_u32() % 6).unwrap();
                let value = if next_u32().is_multiple_of(3) {
                    None
                } else {
                    Some(format!("m-{number}-{index}").into_bytes())
                };
                m_writes.push((main_keys[index].clone(), value));
            }
            if number.is_multiple_of(7) || number == 65 {
                let index = usize::try_from(next_u32() % 4).unwrap();
                let value = if next_u32().is_multiple_of(3) {
                    None
                } else {
                    Some(format!("c-{number}-{index}").into_bytes())
                };
                c_writes.push((child_keys[index].clone(), value));
            }
            apply(&mut main_model, number, &m_writes);
            apply(&mut child_model, number, &c_writes);
            let child_batch =
                if c_writes.is_empty() { Vec::new() } else { vec![(child.clone(), c_writes)] };
            let _ = history.commit(m_writes, child_batch);
            let _ = snapshots.insert(number, (main_model.clone(), child_model.clone()));
            if (number + 1).is_multiple_of(limits::SEGMENT_BLOCKS) {
                crate::store::tests::drain(&history.store);
            }
            if number == 96 {
                check(&history.store, &[63, 65, 80, 96], &snapshots);
            }
            if number == 2 * HISTORY_BLOCKS_PER_FILE - 1 {
                check(&history.store, &[63, 65, 96, 127], &snapshots);
                history.store.close_all().unwrap();
                check(&history.store, &[63, 65, 96, 127], &snapshots);
            }
        }
        let tip = history.store.authority_set().head().unwrap().header().number;
        check(&history.store, &[63, 70, 127, tip], &snapshots);
        let reopened = history.reopened();
        check(&reopened.store, &[63, 70, 127, tip], &snapshots);

        // Refused admission fails cleanly on exact and cursor reads.
        let mut refuse = crate::tests::observed_charge(|_| false);
        let (row, _) = exact(
            reopened.store.core(),
            &main_entry,
            &main_keys[0],
            tip,
            &crate::store::Hold::Work(reopened.store.core().lease(tip)),
            Provenance::Reported,
            &mut refuse,
        );
        assert!(matches!(row, Err(error) if error.kind() == crate::ErrorKind::Exhausted));

        // A list that is out of order, or names a key twice, is refused.
        let head = reopened.store.authority_set().head().unwrap().clone();
        for prefixes in
            [[main_keys[1].clone(), main_keys[0].clone()], [prefix.to_vec(), main_keys[0].clone()]]
        {
            let rows = reopened.store.read_view().as_of_rows(
                &head,
                main_entry.clone(),
                tip,
                Arc::from(prefixes),
                None,
                2,
                TEST_BATCH_BYTES,
                Provenance::Applied,
                shukuzo_core::memory::Charge::default(),
            );
            assert!(matches!(rows, Err(StoreError::InvalidPrefix)));
        }
    }

    #[test]
    fn key_write_ranges_and_finalized_number_match_history() {
        let (history, entry, [key0, _, key2], head) = history_fixture();
        let view = history.store.read_view();
        let mut admit = shukuzo_core::memory::Charge::default();

        assert_eq!(view.finalized_number(&history.store.chain().genesis_hash()).unwrap(), Some(0));
        assert_eq!(view.finalized_number(&head.hash()).unwrap(), Some(HEAD_BLOCK));
        assert_eq!(view.finalized_number(&H256::repeat_byte(0xAA)).unwrap(), None);

        let ranges0 =
            view.key_write_ranges(&head, &entry, &key0, &(0..=HEAD_BLOCK), &mut admit).unwrap();
        assert!(ranges0.iter().any(|range| range.contains(&FIRST_WRITE_BLOCK)), "{ranges0:?}");
        assert!(ranges0.iter().any(|range| range.contains(&SECOND_WRITE_BLOCK)), "{ranges0:?}");
        let ranges2 =
            view.key_write_ranges(&head, &entry, &key2, &(0..=HEAD_BLOCK), &mut admit).unwrap();
        assert!(!ranges2.iter().any(|range| range.contains(&FIRST_WRITE_BLOCK)), "{ranges2:?}");
        assert!(ranges2.iter().any(|range| range.contains(&SECOND_WRITE_BLOCK)), "{ranges2:?}");
    }

    #[test]
    fn key_write_ranges_of_held_blocks_start_after_the_drained_ones() {
        let key = [&[0x42_u8; 32], b"key".as_slice()].concat();
        let mut history = crate::store::drain::tests::History::new(
            HISTORY_BLOCKS_PER_FILE,
            vec![(None, vec![(b"other".to_vec(), Some(vec![0]))])],
        );
        for _ in 0..limits::SEGMENT_BLOCKS {
            let _ = history.commit(Vec::new(), Vec::new());
        }
        crate::store::drain::tests::drain_frozen(&history.store);
        let _ = history.commit(vec![(key.clone(), Some(vec![1]))], Vec::new());

        let head = history.store.authority_set().head().unwrap().clone();
        let number = head.header().number;
        let ranges = history
            .store
            .read_view()
            .key_write_ranges(
                &head,
                &Entry::Main(Entry::of(&key).into_owned()),
                &key,
                &(0..=number),
                &mut shukuzo_core::memory::Charge::default(),
            )
            .unwrap();
        assert_eq!(ranges, core::slice::from_ref(&(number..=number)));
    }

    #[test]
    fn as_of_rows_keep_memory_charge_until_rows_drop() {
        let (history, entry, [key0, _, _], head) = history_fixture();
        let view = history.store.read_view();
        let prefix = Entry::of(&key0).bytes().to_vec();

        for block in [BEFORE_SECOND_BLOCK, HEAD_BLOCK] {
            let budget = Arc::new(shukuzo_core::memory::Budget::try_new(1 << 20).unwrap());
            let mut cursor = view
                .as_of_rows(
                    &head,
                    entry.clone(),
                    block,
                    Arc::from([prefix.clone()]),
                    None,
                    2,
                    TEST_BATCH_BYTES,
                    Provenance::Reported,
                    budget.charge(0).unwrap(),
                )
                .unwrap();
            let (batch, _) = cursor.next_admitted().unwrap();
            drop(cursor);
            let batch = batch.unwrap();
            assert_ne!(batch.as_slice().len(), 0, "block {block}");
            let expected_min: usize = batch
                .as_slice()
                .iter()
                .map(|row| size_of::<file::Row>() + file::raw::RowFacts::capacity(row))
                .sum();
            let charged = budget.limit() - budget.remaining();
            assert!(
                charged >= expected_min,
                "batch at {block} must stay charged after cursor drop: charged={charged}, expected_min={expected_min}"
            );
            drop(batch);
            assert_eq!(
                budget.remaining(),
                budget.limit(),
                "dropping batch at {block} releases charge"
            );
        }

        // Tight budget refuses cleanly before handing out a batch.
        let tight = Arc::new(shukuzo_core::memory::Budget::try_new(128).unwrap());
        let mut cursor = view
            .as_of_rows(
                &head,
                entry.clone(),
                BEFORE_SECOND_BLOCK,
                Arc::from([prefix.clone()]),
                None,
                2,
                TEST_BATCH_BYTES,
                Provenance::Reported,
                tight.charge(0).unwrap(),
            )
            .unwrap();
        let (result, _) = cursor.next_admitted().unwrap();
        assert!(
            matches!(result, Err(StoreError::InsufficientMemory)),
            "expected memory refusal under tight budget, got {result:?}"
        );

        // Output byte limit splits batches by row bytes and resumes without skipping keys.
        let mut byte_limited = view
            .as_of_rows(
                &head,
                entry,
                BEFORE_SECOND_BLOCK,
                Arc::from([prefix]),
                None,
                16,
                1,
                Provenance::Reported,
                shukuzo_core::memory::Charge::default(),
            )
            .unwrap();
        let (first, _) = byte_limited.next_admitted().unwrap();
        let first = first.unwrap();
        assert_eq!(first.as_slice().len(), 1);
        let (second, _) = byte_limited.next_admitted().unwrap();
        let second = second.unwrap();
        assert_eq!(second.as_slice().len(), 1);
        assert_ne!(first.as_slice()[0].key(), second.as_slice()[0].key());
    }
}
