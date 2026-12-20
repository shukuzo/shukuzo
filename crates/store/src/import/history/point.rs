use core::cmp::Ordering;
use core::ops::{Bound, ControlFlow, RangeInclusive};
use core::{fmt, mem};
use std::collections::BTreeMap;
use std::sync::Arc;

use either::Either;
use parity_scale_codec::Encode as _;
use shukuzo_core::merkle::{Entry, StorageBytes};
use sp_core::H256;

use crate::StoreError;
pub(crate) use crate::availability::Provenance;
use crate::file::raw::StorageRow;
use crate::file::{self, Kind, Storage};
use crate::import::cursor::FileReads;
use crate::import::history::merge::{self, Head, Heap};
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
    /// The prefix every key read starts with.
    pub prefix: Vec<u8>,
    /// The most one batch holds.
    pub limit: Limit,
    /// Whether the rows carry the block that wrote them.
    pub provenance: Provenance,
    /// The admission each batch's workspace is charged to.
    pub admit: shukuzo_core::memory::Charge,
}

/// Logical positions and admitted decoded tails; each batch releases its physical sources.
pub struct Rows<R: StorageRow> {
    core: Arc<Core>,
    chain: H256,
    entry: Entry,
    block: u32,
    prefix: Vec<u8>,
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
    /// Bounded historical flat walk when this cursor serves an applied historical block.
    historical: Option<Box<HistoricalRows>>,
    hold: crate::store::Hold,
    /// The row type each batch hands out.
    handed: core::marker::PhantomData<fn() -> R>,
}

impl<R: StorageRow> fmt::Debug for Rows<R> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut shown = f.debug_struct("Rows");
        let _ = shown.field("chain", &self.chain).field("block", &self.block);
        shown.field("prefix", &self.prefix).field("ended", &self.ended).finish_non_exhaustive()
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
    /// The current page's upper-bound result; prefix, upper key and window stay fixed for this
    /// source's walk, including when a retained merge resumes in another batch.
    bounds: Option<(u32, bool)>,
    /// The cursor's lower bound, until the walk passes it within its first page.
    from: Bound<Vec<u8>>,
    /// The blocks whose versions this source serves; earlier ones are the snapshot's.
    window: file::raw::paged::Window,
    /// The least run at or after the cursor with a version this source serves.
    head: Option<file::raw::paged::Walked>,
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
        chain: &H256,
        request: Request,
        hold: crate::store::Hold,
        publication: Arc<crate::state::kept::Publication>,
    ) -> Self {
        let seed = Seed::state(
            &publication.committed().published,
            &request.entry,
            request.block,
            request.provenance,
        );
        Self::from_seed(core, chain, request, hold, publication, seed)
    }

    pub(crate) fn from_seed(
        core: Arc<Core>,
        chain: &H256,
        request: Request,
        hold: crate::store::Hold,
        publication: Arc<crate::state::kept::Publication>,
        seed: Seed,
    ) -> Self {
        let Request { entry, block, prefix, limit, provenance, admit } = request;
        let branch = Arc::clone(publication.layers(block).branch);
        Self {
            core,
            chain: *chain,
            entry,
            block,
            prefix,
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
            historical: None,
            hold,
            handed: core::marker::PhantomData,
        }
    }

    /// The next batch's row limit.
    pub(crate) fn batch(&self) -> usize {
        self.rows
    }

    /// The entry prefix every key of this cursor begins with (empty for child tries).
    pub(crate) fn prefix(&self) -> &[u8] {
        &self.prefix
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
        crate::finality::admission(&mut self.admit, bytes)?;
        let lower = match from {
            Bound::Unbounded => Bound::Included(self.prefix.as_slice()),
            bound @ (Bound::Included(_) | Bound::Excluded(_)) => bound,
        };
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
        #[expect(clippy::disallowed_methods, reason = "an unbounded cursor has no kept lower key")]
        let frame = Frame {
            provenance: self.provenance,
            published,
            branch: &self.layers.1,
            entry: &self.entry,
            block: self.block,
            prefix: self.prefix.as_slice(),
            from: &self.from,
            to: self.to.as_ref().map(Vec::as_slice),
            from_bytes: bound_key(&self.from).map_or(0, <[u8]>::len),
            chain: self.chain,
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
    /// The prefix every key read starts with.
    prefix: &'frame [u8],
    /// The cursor's lower bound.
    from: &'frame Bound<Vec<u8>>,
    /// The cursor's upper bound.
    to: Bound<&'frame [u8]>,
    /// The bytes of the lower bound's key, which each source opened from it admits.
    from_bytes: usize,
    /// The genesis hash, which names the files read.
    chain: H256,
    /// The blocks of one file range.
    blocks_per_file: u32,
    boundary: u32,
    core: &'frame Core,
    /// Minimum raw head required to continue an existing merge without reseeking.
    continue_at: Option<&'frame [u8]>,
}

impl Frame<'_> {
    /// Whether `key` belongs to the entry read.
    fn wanted(&self, key: &[u8]) -> bool {
        !matches!(self.entry, Entry::Main(wanted) if *wanted != Entry::of(key))
    }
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
pub(crate) fn batch<T, Counted: Default + PartialEq>(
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
    let from_bytes = frame.from_bytes;
    if flat {
        inputs.push(Input {
            source: Source::Flat(flat_rows(
                &frame.published.published.view,
                frame.entry,
                frame.prefix,
                &frame.from.as_ref().map(Vec::as_slice),
                &frame.to,
                reserve,
            )?),
            ended: false,
        });
    } else {
        open_files(frame, inputs, snapshot, from_bytes, lent, reserve)?;
    }
    open_held(frame, inputs, held, reserve)?;
    open_indexed(frame, inputs, from_bytes, reserve)
}

/// Opens the entry's changes files and snapshot as sources, each from the bounds and one
/// admission.
fn open_files<'frame, F: FnMut(usize) -> Result<(), StoreError>>(
    frame: &Frame<'frame>,
    inputs: &mut Vec<Input<'static>>,
    snapshot: Option<Catalogued<'frame>>,
    from_bytes: usize,
    lent: &mut Lent,
    reserve: &mut F,
) -> Result<(), StoreError> {
    let (entry, block) = (frame.entry, frame.block);
    let (chain, blocks_per_file) = (frame.chain, frame.blocks_per_file);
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
            let source = file_source(opened, frame, window, from_bytes, lent, reserve)?;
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
    from_bytes: usize,
    lent: &mut Lent,
    reserve: &mut F,
) -> Result<Option<Source<'static>>, StoreError> {
    let (from, prefix, to) = (frame.from, frame.prefix, frame.to);
    let from_key = match from {
        Bound::Unbounded => prefix,
        Bound::Included(key) | Bound::Excluded(key) => key.as_slice(),
    };
    // reason: the kept fences tell, with no reader, whether the region holds a key in the
    // cursor's bounds and whether its first key is after the cursor's bound.
    let fenced = match opened.1.bounds().get().map(Option::as_ref) {
        None => false,
        Some(None) => return Ok(None),
        Some(Some(bounds)) => {
            let (first_key, last) = (&*bounds.first, &*bounds.last);
            let past = match from {
                Bound::Excluded(_) => from_key >= last,
                Bound::Included(_) | Bound::Unbounded => from_key > last,
            };
            let beyond = match to {
                Bound::Included(to) => first_key > to,
                Bound::Excluded(to) => first_key >= to,
                Bound::Unbounded => false,
            } || (first_key > prefix && !first_key.starts_with(prefix));
            if past || beyond {
                return Ok(None);
            }
            from_key < first_key
        }
    };
    if fenced {
        return Ok(Some(Source::Fenced(Fenced { opening: Some(opened), window })));
    }
    reserve(from_bytes.max(prefix.len()))?;
    let start = match from {
        Bound::Unbounded => Bound::Included(Vec::from(prefix)),
        bound @ (Bound::Included(_) | Bound::Excluded(_)) => bound.clone(),
    };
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
    let (child, _) = storage(frame.entry, &[]);
    let trie = Trie::of(child);
    if !frame.branch.wrote(trie) {
        return Ok(());
    }
    reserve(3 * size_of::<Input<'static>>())?;
    let cursor = match cursor {
        Some(cursor) => cursor,
        None => {
            reserve(Cursor::bytes())?;
            let from = match frame.from {
                Bound::Unbounded => Bound::Included(frame.prefix),
                bound @ (Bound::Included(_) | Bound::Excluded(_)) => {
                    bound.as_ref().map(Vec::as_slice)
                }
            };
            frame.branch.cursor(trie, &from)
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
    from_bytes: usize,
    reserve: &mut F,
) -> Result<(), StoreError> {
    let (entry, block) = (frame.entry, frame.block);
    let (prefix, from) = (frame.prefix, frame.from);
    let (published, boundary) = (frame.published, frame.boundary);
    for (&first, index) in published.published.indexes.iter().rev() {
        if first > block || index.last().is_none_or(|last| last <= boundary) {
            continue;
        }
        let Some(keys) = index.keys(entry) else { continue };
        reserve(3 * size_of::<Input<'static>>() + from_bytes)?;
        reserve(prefix.len())?;
        let start = match from {
            Bound::Unbounded => Bound::Included(Vec::from(prefix)),
            bound @ (Bound::Included(_) | Bound::Excluded(_)) => bound.clone(),
        };
        inputs.push(Input {
            source: Source::Indexed(Indexed {
                keys: keys.clone(),
                from: start,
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
        crate::finality::admission(admit, *used - *reserved)?;
        *reserved = *used;
    }
    Ok(())
}

fn flat_rows<F: FnMut(usize) -> Result<(), StoreError>>(
    tables: &Arc<crate::store::view::View>,
    entry: &Entry,
    prefix: &[u8],
    from: &Bound<&[u8]>,
    to: &Bound<&[u8]>,
    reserve: &mut F,
) -> Result<Flat, StoreError> {
    let (from, to) = (*from, *to);
    let child_bytes = match entry {
        Entry::Child(child) => {
            sp_storage::well_known_keys::DEFAULT_CHILD_STORAGE_KEY_PREFIX.len() + child.len()
        }
        Entry::Main(_) | Entry::Extrinsics | Entry::Index(_) => 0,
    };
    reserve(3 * size_of::<Input<'static>>() + child_bytes)?;
    let child = match entry {
        Entry::Child(child) => Some(
            [sp_storage::well_known_keys::DEFAULT_CHILD_STORAGE_KEY_PREFIX, child.as_ref()]
                .concat(),
        ),
        Entry::Main(_) | Entry::Extrinsics | Entry::Index(_) => None,
    };
    let lower = match from {
        Bound::Unbounded => Bound::Included(prefix),
        bound @ (Bound::Included(_) | Bound::Excluded(_)) => bound,
    };
    reserve(flat_range_bytes(child.as_ref(), &lower, &to)?)?;
    let native = match child {
        None => Either::Left((tables.head()?.range::<&[u8]>((lower, to))?, None)),
        Some(child) => {
            let rows = tables.child_head()?.range((
                lower.map(|key| (child.as_slice(), key)),
                to.map(|key| (child.as_slice(), key)),
            ))?;
            Either::Right((child, rows, None))
        }
    };
    Ok(Flat { capacity: 0, native, view: Arc::clone(tables), head: None })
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
        let (prefix, to) = (frame.prefix, frame.to);
        let window = self.window;
        // Bound: pass runs until a wanted version, the upper bound, EOF or an error.
        let head = loop {
            let Some(at) = self.next else { break None };
            // reason: a run with no version this source serves is passed without loading it,
            // unless its key ends the walk; the walk reaches only keys at or after the prefix, so
            // every key after one past the bounds is past them too.
            let Some(walked) = self.pages.pass(
                decoding,
                at,
                window,
                |key: &[u8]| past_bounds(key, prefix, &to),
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
            if past_bounds(key, prefix, &to) {
                self.next = None;
                break None;
            }
            if !frame.wanted(key) {
                continue;
            }
            if walked.chosen().is_some_and(|(version, _)| version >= window.lower) {
                break Some(walked);
            }
        };
        self.head = head;
        Ok(())
    }

    fn head(&self) -> Option<(&[u8], u32)> {
        let walked = self.head.as_ref()?;
        // reason: a Keys source's head is a run that chose a version.
        let (block, _) = walked.chosen().expect("a Keys head has a chosen version");
        Some((walked.key(), block))
    }

    fn length(&self) -> Option<usize> {
        let walked = self.head.as_ref()?;
        // reason: a Keys source's head is a run that chose a version.
        let (_, payload) = walked.chosen().expect("a Keys head has a chosen version");
        Some(walked.key().len() + payload)
    }

    fn take<R: StorageRow, F: FnMut(usize) -> Result<(), StoreError>>(
        &mut self,
        decoding: &mut file::raw::paged::Decoding,
        reserve: &mut F,
    ) -> Result<R, StoreError> {
        // reason: the merge takes only a source that has a head.
        let walked = self.head.take().expect("a merge source holds a row");
        // reason: a Keys source's head is a run that chose a version.
        let (_, payload) = walked.chosen().expect("a Keys head has a chosen version");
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
    /// Steps to the next row in the prefix. A row is decoded once here and once more only if its
    /// key wins. `applied` is the block an applied row is written at.
    fn advance<R: StorageRow>(
        &mut self,
        entry: &Entry,
        prefix: &[u8],
        provenance: Provenance,
        applied: u32,
    ) -> Result<(), StoreError> {
        let row = match &mut self.native {
            Either::Left((rows, _)) => rows.next().transpose()?.map(Either::Left),
            Either::Right((child, rows, _)) => match rows.next().transpose()? {
                Some((key, row)) if key.value().0 == child.as_slice() => {
                    Some(Either::Right((key, row)))
                }
                Some(_) | None => None,
            },
        };
        self.head = None;
        if let Some(row) = row {
            let value = flat_value(&row);
            let key = flat_key(&row);
            if key.starts_with(prefix)
                && !matches!(entry, Entry::Main(wanted) if *wanted != Entry::of(key))
            {
                // reason: a value-only row orders at the applied block, below every later indexed
                // or held write or deletion; only a block projection reads its write.
                let written = match provenance {
                    Provenance::Reported => value.history.block,
                    Provenance::Applied => applied,
                };
                let held = StorageBytes { hashed: value.hashed, bytes: value.payload() };
                let length = key.len() + R::payload_bytes(Some(held));
                self.head = Some((row, written, length));
            }
        }
        Ok(())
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
    fn advance(&mut self, frame: &Frame<'_>) {
        self.stands = false;
        // Bound: each pass consumes one held key or stops at the first match or upper bound.
        while let Some((key, place)) = self.cursor.write() {
            if past_bounds(key, frame.prefix, &frame.to) {
                break;
            }
            if frame.wanted(key) && place.number() > frame.boundary {
                self.stands = true;
                break;
            }
            self.cursor.advance();
        }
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
        let (prefix, to) = (frame.prefix, frame.to);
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
            if !key.starts_with(prefix)
                || match to {
                    Bound::Included(to) => **key > *to,
                    Bound::Excluded(to) => **key >= *to,
                    Bound::Unbounded => false,
                }
            {
                break None;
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

impl Head for Input<'_> {
    /// The least key this source holds and its version's block, whose value is read only if the
    /// key wins.
    fn head(&self) -> Option<(&[u8], u32)> {
        match &self.source {
            Source::Flat(flat) => flat.head(),
            Source::Held(held) => held.head(),
            Source::Keys(keys) => keys.head(),
            Source::Fenced(fenced) => fenced.head(),
            Source::Indexed(indexed) => indexed.head(),
        }
    }

    fn fenced(&self) -> bool {
        matches!(self.source, Source::Fenced(_))
    }
}

impl Input<'_> {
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
            Source::Flat(flat) => flat.advance::<R>(
                frame.entry,
                frame.prefix,
                frame.provenance,
                frame.published.published.view.applied,
            )?,
            Source::Held(held) => held.advance(frame),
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

/// Whether `key` is outside the keys under `prefix` and up to `to`.
fn past_bounds(key: &[u8], prefix: &[u8], to: &Bound<&[u8]>) -> bool {
    !key.starts_with(prefix)
        || match *to {
            Bound::Included(to) => key > to,
            Bound::Excluded(to) => key >= to,
            Bound::Unbounded => false,
        }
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

fn bound_key(bound: &Bound<Vec<u8>>) -> Option<&[u8]> {
    match bound {
        Bound::Included(key) | Bound::Excluded(key) => Some(key),
        Bound::Unbounded => None,
    }
}

fn storage<'point>(
    entry: &'point Entry,
    key: &'point [u8],
) -> (Option<&'point [u8]>, &'point [u8]) {
    match entry {
        Entry::Main(_) => (None, key),
        Entry::Child(child) => (Some(child.as_ref()), key),
        // reason: `History::point_rows` and `point_row` admit only main and child storage entries.
        Entry::Extrinsics | Entry::Index(_) => {
            unreachable!("point rows constructor accepts storage entries")
        }
    }
}

impl<R: StorageRow + handout::Handout<R>> Iterator for Rows<R> {
    type Item = (Result<Vec<R>, StoreError>, Reads);
    fn next(&mut self) -> Option<Self::Item> {
        if let Some(historical) = &mut self.historical {
            return historical.next_storage::<R>(&self.hold);
        }
        self.next_batch(None)
    }
}

pub(crate) mod handout;

/// A cursor's next batch and the reads it made, `None` once it ended.
pub(crate) type Batch<T> = Option<(Result<Vec<T>, StoreError>, Reads)>;

/// Per-file read counters: the file, bytes read, payload decodes and metadata frame decodes.
pub(crate) type Reads = Vec<FileReads>;

/// The bytes one counter row of [`Reads`] takes.
const READ_ROW_BYTES: usize = size_of::<FileReads>();

/// The source [`select`] chose for a key's version.
#[expect(
    clippy::large_enum_variant,
    reason = "a selection is returned once and taken apart at once; boxing its reader would allocate on every file read"
)]
pub(crate) enum Selected<'catalogue, 'selection> {
    /// A held file of the catalogue, the block of the version it serves and, for a changes file,
    /// the reader that read the key's Keys entry there, with the version it chose.
    File { source: Catalogued<'catalogue>, written: u32, keys: Option<Reader<'catalogue>> },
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

/// A changes file's reader and the version a key index chose in it.
pub(crate) struct Reader<'file> {
    /// The file's pages.
    pub pages: file::raw::paged::Pages<'file>,
    /// The decoding the file's reads use.
    pub decoding: file::raw::paged::Decoding,
    /// The version the key index chose, none where it holds no version of the key.
    pub chosen: Option<file::raw::paged::Selected>,
}

/// The source serving `key`'s latest version at or before `block`: the greatest version the key
/// indexes of `published`'s unapplied ranges hold, newest range first; else the key's flat row,
/// whose value answers where its block is not after `block`, and whose ranges otherwise name the
/// closed range whose changes files hold the version; unless the entry's snapshot at or before
/// `block` is newer. A snapshot serves its own point as the version (SHUKUZO 3.7). `None` is
/// absence. A version an index or a row names above the boundary whose file is not held refuses,
/// since such a file is held until it drops. `admit` admits each Keys reader with its counter
/// record, and its run, before either is allocated; `stats` receives the counters of each Keys
/// reader selection drops as it drops it, and the returned reader keeps its own. The selected file
/// borrows its record from `catalogue`, a publication's or a clone outliving it. A reader's
/// `selection`, where it gives one, supplies the entry's sources and keeps the readers of the
/// closed ranges' changes files it opens for the entry's later keys, which read each without
/// opening it again; the selected file is then one it holds.
pub(crate) fn select<'catalogue, 'selection>(
    lookup: &Lookup<'_, 'catalogue>,
    point: &EntryKey<'_>,
    block: u32,
    admit: &mut shukuzo_core::memory::Charge,
    mut stats: Option<&mut Reads>,
    input: Either<&'selection mut crate::state::kept::Selection, Seed>,
) -> Result<Option<Selected<'catalogue, 'selection>>, StoreError> {
    let Lookup { core, tables, catalogue, indexes, blocks_per_file } = *lookup;
    let entry = point.entry;
    crate::finality::admission(admit, 2 * entry.encoded_size())?;
    let (boundary, catalogued, mut selection) = match input {
        Either::Left(reader) => (reader.boundary(), None, Some(reader)),
        Either::Right(seed) => {
            let (at, snapshot) = seed.source(&tables.published, catalogue, entry);
            (at, snapshot, None)
        }
    };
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
        catalogued,
    };
    // A boundary at or after the block serves the point before any recorded version can.
    if boundary.is_some_and(|at| at >= block) {
        return Ok(reading.selected(selection));
    }
    let by_indexes = reading.by_indexes(&mut selection, &mut stats)?;
    let below = match by_indexes {
        ControlFlow::Break(answer) => return Ok(answer),
        ControlFlow::Continue(below) => below,
    };
    let by_range = reading.by_closed_range(&mut selection, &mut stats, below)?;
    let (last, before) = match by_range {
        ControlFlow::Break(answer) => return Ok(answer),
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
/// boundary, snapshot and snapshot file.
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
    catalogued: Option<Catalogued<'catalogue>>,
}

/// How a step of the walk below the block ends: the version that answers, or the last range left
/// and the block below it, where the walk goes on.
type Continued<'catalogue, 'selection> =
    ControlFlow<Option<Selected<'catalogue, 'selection>>, (Option<u32>, u32)>;

impl<'catalogue> Reading<'_, 'catalogue> {
    /// The snapshot, which serves the point where no recorded version after it does.
    fn selected<'selection>(
        &self,
        reader: Option<&'selection mut crate::state::kept::Selection>,
    ) -> Option<Selected<'catalogue, 'selection>> {
        match reader {
            Some(reader) => reader.snapshot_file().map(|(from, file)| Selected::Held {
                opened: file,
                written: from,
                chosen: None,
            }),
            None => self.catalogued.map(|source| Selected::File {
                source,
                written: source.key.1,
                keys: None,
            }),
        }
    }

    /// The version a held changes file holds, unless it is at or below the boundary, whose
    /// snapshot then serves it.
    fn held_version<'selection>(
        &self,
        current: Option<&'selection mut crate::state::kept::Selection>,
        at: usize,
        index: usize,
        version: file::raw::paged::Selected,
    ) -> Option<Selected<'catalogue, 'selection>> {
        if self.boundary.is_some_and(|bound| version.block() <= bound) {
            return self.selected(current);
        }
        current.map(|opened| Selected::Held {
            opened: opened.file(at, index),
            written: version.block(),
            chosen: Some(version),
        })
    }

    // reason: a selection keeps its changes files' readers open, so a later key reads each again
    // without opening it, choosing the version as `ranged` does.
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
    fn by_indexes<'selection>(
        &mut self,
        selection: &mut Option<&'selection mut crate::state::kept::Selection>,
        stats: &mut Option<&mut Reads>,
    ) -> Result<ControlFlow<Option<Selected<'catalogue, 'selection>>, u32>, StoreError> {
        let EntryKey { entry, key } = self.point;
        let (block, boundary, blocks_per_file) = (self.block, self.boundary, self.blocks_per_file);
        let mut below = block;
        // reason: an index is keyed by its file range's first block, so the ranges from the block's
        // down to the first index's are found by number; a block before the first index has none.
        let lowest = self.indexes.keys().next().copied();
        let mut next = Some(block / blocks_per_file * blocks_per_file)
            .filter(|first| lowest.is_some_and(|lowest| lowest <= *first));
        // Bound: each step goes back one file range to the lowest index.
        while let Some(first) = next {
            next = first
                .checked_sub(blocks_per_file)
                .filter(|lower| lowest.is_some_and(|lowest| lowest <= *lower));
            let Some(index) = self.indexes.get(&first) else {
                // reason: a range between two indexes may hold none; the next lower index follows.
                next = self.indexes.iter().rev().find(|(at, _)| **at < first).map(|(at, _)| *at);
                continue;
            };
            if boundary.is_some_and(|at| index.blocks().1 <= at) {
                break;
            }
            let Some(place) = index.place(entry, key, block) else {
                let Some(before) = first.checked_sub(1) else {
                    return Ok(ControlFlow::Break(self.selected(selection.take())));
                };
                below = before;
                continue;
            };
            if let Some(held) = selection.as_deref_mut() {
                let (range, file, chosen) =
                    self.held_place(held, first / blocks_per_file, place, stats)?;
                if boundary.is_some_and(|at| chosen.block() <= at) {
                    return Ok(ControlFlow::Break(self.selected(selection.take())));
                }
                return Ok(ControlFlow::Break(selection.take().map(|opened| Selected::Held {
                    opened: opened.file(range, file),
                    written: chosen.block(),
                    chosen: Some(chosen),
                })));
            }
            let (source, written, reader) =
                indexed(self.core, self.catalogue, entry, block, place, self.admit)?;
            if boundary.is_some_and(|at| written <= at) {
                counted(stats, &source.held.record().file, reader.pages.reads())?;
                return Ok(ControlFlow::Break(self.selected(selection.take())));
            }
            return Ok(ControlFlow::Break(Some(Selected::File {
                source,
                written,
                keys: Some(reader),
            })));
        }
        Ok(ControlFlow::Continue(below))
    }

    /// A closed range's Keys hold its versions, so the block's range is read before the row when
    /// no index holds it: a version there at or before the block answers, and a miss leaves the
    /// earlier ranges. A range before it is applied, so its row answers first. The walk of the
    /// indexes leaves `below` at the block only where no index covers it: the greatest index at
    /// or before the block either ends before it or moved `below` before its first block. Where
    /// none answers, the walk goes on with the last range left and the block below it.
    fn by_closed_range<'selection>(
        &mut self,
        selection: &mut Option<&'selection mut crate::state::kept::Selection>,
        stats: &mut Option<&mut Reads>,
        below: u32,
    ) -> Result<Continued<'catalogue, 'selection>, StoreError> {
        let range = below / self.blocks_per_file;
        if below != self.block {
            return Ok(ControlFlow::Continue((Some(range), below)));
        }
        let found = match selection.as_deref_mut() {
            Some(selection) => self.open_version(selection, range, below, stats)?.map(Either::Left),
            None => {
                ranged(self.core, self.catalogue, &self.point, range, below, self.admit, stats)?
                    .map(Either::Right)
            }
        };
        match found {
            Some(Either::Left((at, index, version))) => {
                let held = self.held_version(selection.take(), at, index, version);
                return Ok(ControlFlow::Break(held));
            }
            Some(Either::Right((source, written, reader))) => {
                return chosen(
                    source,
                    written,
                    reader,
                    self.boundary,
                    || self.selected(None),
                    stats,
                )
                .map(ControlFlow::Break);
            }
            None => {}
        }
        let before = (range * self.blocks_per_file).saturating_sub(1);
        Ok(ControlFlow::Continue((range.checked_sub(1), before)))
    }

    /// The version the flat row names: its own where it is not after the block, else the
    /// greatest range at or before `last` that the key was written in, unless that range holds
    /// only later ones, when the range before it does.
    fn by_flat<'selection>(
        &mut self,
        mut selection: Option<&'selection mut crate::state::kept::Selection>,
        stats: &mut Option<&mut Reads>,
        last: Option<u32>,
        below: u32,
    ) -> Result<Option<Selected<'catalogue, 'selection>>, StoreError> {
        let EntryKey { entry, key } = self.point;
        let (block, boundary, blocks_per_file) = (self.block, self.boundary, self.blocks_per_file);
        let row = match selection.as_deref_mut() {
            Some(selection) => selection.flat(self.tables, entry, key, self.admit)?,
            None => flat(self.tables, &self.point, self.admit)?,
        };
        let Some(row) = row else { return Ok(None) };
        let held = row.history();
        if held.block <= block {
            // A snapshot at or after a deletion holds the key's absence.
            let written = held.block;
            if row.value().is_none() && boundary.is_some_and(|at| at >= written) {
                return Ok(None);
            }
            let snapshot = self.catalogued.map(|file| file.key.1).filter(|at| *at >= written);
            return Ok(Some(Selected::Flat { row, written, snapshot }));
        }
        let mut range = last.and_then(|last| held.latest(last));
        // Bound: visit strictly earlier written ranges until a version, the snapshot boundary,
        // exhaustion or an error.
        while let Some(at) = range {
            if boundary.is_some_and(|bound| bound / blocks_per_file > at) {
                return Ok(self.selected(selection));
            }
            let found = match selection.as_deref_mut() {
                Some(selection) => {
                    self.open_version(selection, at, below, stats)?.map(Either::Left)
                }
                None => {
                    ranged(self.core, self.catalogue, &self.point, at, below, self.admit, stats)?
                        .map(Either::Right)
                }
            };
            match found {
                Some(Either::Left((opened, index, version))) => {
                    return Ok(self.held_version(selection, opened, index, version));
                }
                Some(Either::Right((source, written, reader))) => {
                    return chosen(
                        source,
                        written,
                        reader,
                        boundary,
                        || self.selected(None),
                        stats,
                    );
                }
                None => {}
            }
            if u64::from(at + 1) * u64::from(blocks_per_file) <= u64::from(below) + 1 {
                // reason: a range whose every block is at or before `below` holds the version the
                // row names it for; pruning drops a range's files below its snapshot, which the
                // boundary names.
                if boundary.is_some_and(|bound| bound >= at * blocks_per_file) {
                    return Ok(self.selected(selection));
                }
                return Err(StoreError::MissingVersion { block: at });
            }
            range = at.checked_sub(1).and_then(|before| held.latest(before));
        }
        Ok(self.selected(selection))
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

/// The version a changes file holds, unless it is at or below the boundary, where the boundary's
/// `snapshot` serves the point instead; the dropped reader's counters go to `stats`.
fn chosen<'catalogue, 'selection, F: FnOnce() -> Option<Selected<'catalogue, 'selection>>>(
    source: Catalogued<'catalogue>,
    written: u32,
    reader: Reader<'catalogue>,
    boundary: Option<u32>,
    snapshot: F,
    stats: &mut Option<&mut Reads>,
) -> Result<Option<Selected<'catalogue, 'selection>>, StoreError> {
    if boundary.is_some_and(|bound| written <= bound) {
        counted(stats, &source.held.record().file, reader.pages.reads())?;
        return Ok(snapshot());
    }
    Ok(Some(Selected::File { source, written, keys: Some(reader) }))
}

/// A child entry's prefixed storage key, admitted before it is allocated.
fn child_prefixed(
    child: &[u8],
    admit: &mut shukuzo_core::memory::Charge,
) -> Result<Vec<u8>, StoreError> {
    let prefix = sp_storage::well_known_keys::DEFAULT_CHILD_STORAGE_KEY_PREFIX;
    crate::finality::admission(admit, child.len() + prefix.len())?;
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
    match entry {
        Entry::Main(_) => {
            crate::state::flat::find(view.head()?, view.values()?, view.graves()?, &key)
        }
        Entry::Child(child) => {
            let child = child_prefixed(child.as_ref(), admit)?;
            crate::state::flat::find(
                view.child_head()?,
                view.child_values()?,
                view.child_graves()?,
                &(child.as_slice(), key),
            )
        }
        // reason: `History::point_row` admits only main and child storage entries.
        Entry::Extrinsics | Entry::Index(_) => {
            unreachable!("point rows constructor accepts storage entries")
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

/// The greatest version of `key` at or before `block` that the changes files of `entry` starting
/// in file range `range` hold, with its file and the Keys reader that chose it. Files overlap
/// only within one range, so a file starting earlier is read only where its blocks pass the
/// version a later one holds. A file whose kept fences place the key on no page is passed with
/// no reader. `admit` admits each reader's workspace with its counter record; `stats` receives
/// the counters of each reader dropped.
fn ranged<'ranges>(
    core: &Core,
    catalogue: &'ranges crate::store::Catalogue,
    point: &EntryKey<'_>,
    range: u32,
    block: u32,
    admit: &mut shukuzo_core::memory::Charge,
    stats: &mut Option<&mut Reads>,
) -> Result<Option<(Catalogued<'ranges>, u32, Reader<'ranges>)>, StoreError> {
    let EntryKey { entry, key } = *point;
    let mut chosen: Option<(Catalogued<'ranges>, u32, Reader<'ranges>)> = None;
    for file in sources(catalogue, entry, range).rev() {
        let (identity @ (kind, from), kept) = file.row();
        let source = Catalogued { key: identity, held: kept };
        if *from > block
            || chosen
                .as_ref()
                .is_some_and(|(_, version, _)| *kept.record().range.blocks().end() <= *version)
        {
            continue;
        }
        let read = (|| {
            let found;
            let (region, opening) = match file.region() {
                Some(region) => (&**region, file::raw::Reads::default()),
                None => {
                    found = file.find(&core.chain.genesis_hash())?;
                    (&*found.0, found.1)
                }
            };
            if region.excludes(key) {
                return Ok(None);
            }
            let pin = kept.held(&core.chain.genesis_hash(), kind);
            let bytes = pin.region_bytes(region)?;
            let sum = bytes.checked_add(READ_ROW_BYTES);
            let retained = sum.ok_or(StoreError::SizeOverflow)?;
            crate::finality::admission(admit, retained)?;
            let mut reader = pin.into_region(region, opening, bytes)?;
            let mut decoding = file::raw::paged::Decoding::default();
            let selected = reader.select(&mut decoding, key, block);
            Ok::<_, StoreError>(Some((reader, decoding, selected)))
        })();
        let (reader, decoding, found) = match read {
            Ok(Some(read)) => read,
            Ok(None) => continue,
            Err(error) => return Err(dropped(error, chosen, stats)),
        };
        let found = match found {
            Ok(found) => found,
            Err(error) => {
                let error = failing(error, reader, &mut |closing| {
                    counted(stats, &kept.record().file, closing.reads())
                });
                return Err(dropped(error, chosen, stats));
            }
        };
        match found {
            Some(version) if chosen.as_ref().is_none_or(|(_, held, _)| version.block() > *held) => {
                let written = version.block();
                let reader = Reader { pages: reader, decoding, chosen: Some(version) };
                if let Some((
                    Catalogued { key: _, held },
                    _,
                    Reader { pages: reader, decoding: _, chosen: _ },
                )) = chosen.replace((source, written, reader))
                {
                    counted(stats, &held.record().file, reader.reads())?;
                }
            }
            _ => counted(stats, &kept.record().file, reader.reads())?,
        }
    }
    Ok(chosen)
}

/// `error`, once `carried` is discarded.
fn failing<R, F: FnMut(R) -> Result<(), StoreError>>(
    error: StoreError,
    carried: R,
    discard: &mut F,
) -> StoreError {
    if let Err(refused) = discard(carried) {
        // reason: the failure names the lookup's cause; a refused record of what it carried
        // follows from it.
        drop(refused);
    }
    error
}

/// `error` once the reader of the version `chosen` holds is dropped with its counters recorded.
fn dropped(
    error: StoreError,
    chosen: Option<(Catalogued<'_>, u32, Reader<'_>)>,
    stats: &mut Option<&mut Reads>,
) -> StoreError {
    match chosen {
        Some((
            Catalogued { key: _, held },
            _,
            Reader { pages: reader, decoding: _, chosen: _ },
        )) => failing(error, reader, &mut |closing| {
            counted(stats, &held.record().file, closing.reads())
        }),
        None => error,
    }
}

/// The version at or before `block` of `key` at a key index's `place`, read from its segment: an
/// array's page alone, or the entry's Keys page. `admit` admits the reader's workspace with its
/// counter record before either is allocated.
fn indexed<'catalogue>(
    core: &Core,
    catalogue: &'catalogue crate::store::Catalogue,
    entry: &Entry,
    block: u32,
    place: &crate::state::index::KeyLocation,
    admit: &mut shukuzo_core::memory::Charge,
) -> Result<(Catalogued<'catalogue>, u32, Reader<'catalogue>), StoreError> {
    let segment = (Kind::Storage(Storage::Changes(entry.clone())), place.segment);
    let found = catalogue.row(&segment);
    let Some((identity @ (kind, _), kept)) = found else {
        return Err(StoreError::MissingSegment { block: place.segment });
    };
    let source = Catalogued { key: identity, held: kept };
    let pin = kept.held(&core.chain.genesis_hash(), kind);
    let (region, opening) = pin.region()?;
    let bytes = pin.region_bytes(&region)?;
    let sum = bytes.checked_add(READ_ROW_BYTES);
    let retained = sum.ok_or(StoreError::SizeOverflow)?;
    crate::finality::admission(admit, retained)?;
    let mut reader = pin.into_region(&region, opening, bytes)?;
    let mut decoding = file::raw::paged::Decoding::default();
    let chosen = indexed_version(&mut reader, &mut decoding, place, block)?;
    Ok((source, chosen.block(), Reader { pages: reader, decoding, chosen: Some(chosen) }))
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
    crate::finality::admission(admit, charged)?;
    file::raw::storage(key, written, value, bytes)
}

/// Exact logical point in the supplied immutable source view. `admit` keeps what the row holds;
/// what the read admits for its readers is released when it returns.
#[expect(
    clippy::too_many_arguments,
    reason = "one exact point borrows its capture, block, provenance and admission"
)]
pub(crate) fn exact_in(
    core: &Arc<Core>,
    published: Arc<Committed>,
    chain: &H256,
    entry: &Entry,
    key: &[u8],
    block: u32,
    version: (Provenance, Seed),
    admit: &mut shukuzo_core::memory::Charge,
) -> (Result<Option<file::Row>, StoreError>, Reads) {
    let (provenance, seed) = version;
    let mut stats = Vec::new();
    let result = (|| {
        let facts = &published.published;
        let point = EntryKey { entry, key };
        let (child, _) = storage(entry, key);
        let branch = published.branch_at(block);
        if let Some(place) = branch.get(Trie::of(child), key) {
            let value = crate::generation::value(branch.changes(place), place.item());
            return flat_row(key, place.number(), value.as_ref(), admit).map(Some);
        }
        if crate::state::kept::holding::flat_available(facts, block)
            && !crate::state::index::holds(&facts.indexes, entry, key, block)
        {
            return flat_answer(&published, &point, provenance, admit);
        }
        // reason: the readers this read opens end with it, so their workspace is admitted beside
        // the caller's charge, which keeps the row alone.
        let mut readers = admit.split(0);
        let row = select_files(
            core,
            chain,
            published,
            &point,
            block,
            &mut readers,
            Some(&mut stats),
            Either::Right(seed),
        )?;
        if let Some(row) = &row {
            admit.absorb(readers.split(row.bytes()));
        }
        Ok(row)
    })();
    (result, stats)
}

/// The row the flat tables answer a point with, reported at the block that wrote it or, for a
/// value-only read, at the applied block.
fn flat_answer(
    published: &Committed,
    point: &EntryKey<'_>,
    provenance: Provenance,
    admit: &mut shukuzo_core::memory::Charge,
) -> Result<Option<file::Row>, StoreError> {
    let EntryKey { entry, key } = *point;
    let view = &published.published.view;
    let found = match entry {
        Entry::Main(_) => crate::state::flat::live(view.head()?, view.values()?, &key)?,
        Entry::Child(child) => {
            let child = child_prefixed(child.as_ref(), admit)?;
            crate::state::flat::live(
                view.child_head()?,
                view.child_values()?,
                &(child.as_slice(), key),
            )?
        }
        // reason: `History::point_row` admits only main and child storage entries.
        Entry::Extrinsics | Entry::Index(_) => {
            unreachable!("point rows constructor accepts storage entries")
        }
    };
    let Some(found) = found else { return Ok(None) };
    // reason: a value-only read never reads `block`, left at the flat state's applied block; a
    // statement selecting `block` reads the row's write.
    let written = match provenance {
        Provenance::Reported => found.history().block,
        Provenance::Applied => view.applied,
    };
    flat_row(key, written, found.value().as_ref(), admit).map(Some)
}

/// The version of `key` at or before `at` that the files of `published` hold, read from its file,
/// or `flat`'s bytes with that version's block where the flat tables hold the value at `block`.
/// A State reads through the publication and selections it owns. A per-call reader keeps the
/// catalogue and ranges only for its call, releasing the publication after selection. `stats`
/// collects per-file counters where the caller returns them; a value read collects none.
#[expect(
    clippy::too_many_arguments,
    reason = "one historical point borrows its block facts, import and a reader's held selection"
)]
pub(crate) fn select_files(
    core: &Core,
    chain: &H256,
    loaded: Arc<Committed>,
    point: &EntryKey<'_>,
    block: u32,
    admit: &mut shukuzo_core::memory::Charge,
    mut stats: Option<&mut Reads>,
    input: Either<&mut crate::state::kept::Selection, Seed>,
) -> Result<Option<file::Row>, StoreError> {
    let key = point.key;
    let blocks_per_file = core.chain.blocks_per_file();
    let published: &Committed = &loaded;
    if let Either::Left(selection) = input {
        let boundary = selection.boundary();
        let lookup = Lookup {
            core,
            tables: published,
            catalogue: &published.published.catalogue,
            indexes: &published.published.indexes,
            blocks_per_file,
        };
        let selected =
            select(&lookup, point, block, admit, stats.as_deref_mut(), Either::Left(selection))?;
        // A State can ask below its history start. A captured point was admitted
        // against the held interval before it entered the reader.
        if selected.is_none()
            && boundary.is_none()
            && !crate::state::kept::holding::flat_available(&published.published, block)
        {
            return Err(StoreError::MissingHistory { block });
        }
        return selected_file(core, chain, &KeyAt { key, block }, selected, admit, &mut stats);
    }
    let catalogue = published.published.catalogue.clone();
    let lookup = Lookup {
        core,
        tables: published,
        catalogue: &catalogue,
        indexes: &published.published.indexes,
        blocks_per_file,
    };
    let selected = select(&lookup, point, block, admit, stats.as_deref_mut(), input)?;
    // reason: the selected file borrows the catalogue or ranges this call keeps.
    drop(loaded);
    if matches!(selected, Some(Selected::File { source: _, written: _, keys: _ })) {
        crate::probe::reach(crate::probe::Site::Detached);
    }
    selected_file(core, chain, &KeyAt { key, block }, selected, admit, &mut stats)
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

/// Reads the chosen version without acquiring another publication or selecting another file.
fn selected_file(
    core: &Core,
    chain: &H256,
    point: &KeyAt<'_>,
    selected: Option<Selected<'_, '_>>,
    admit: &mut shukuzo_core::memory::Charge,
    stats: &mut Option<&mut Reads>,
) -> Result<Option<file::Row>, StoreError> {
    let key = point.key;
    let length = key.len();
    let (Catalogued { key: (kind, _), held: record }, written, keys) = match selected {
        Some(Selected::File { source, written, keys }) => (source, written, keys),
        Some(Selected::Flat { row, written, snapshot }) => {
            let value = row.value();
            let answer = flat_row(key, snapshot.unwrap_or(written), value.as_ref(), admit)?;
            return Ok(Some(if snapshot.is_some() { answer.seed() } else { answer }));
        }
        Some(Selected::Held { opened, written, chosen }) => {
            return read_held(core, opened, written, chosen, point, admit, stats);
        }
        None => {
            return Ok(None);
        }
    };
    let answering = Answering::of(kind);
    let file = record.record().file;
    // A recorded changes file's point continues on the reader that read its Keys run, whose
    // workspace and counter record selection admitted. Each reader's admission includes its
    // record, so every exit after it records what the point read.
    let (mut reader, mut decoding, chosen) = match keys {
        Some(Reader { pages: reader, decoding, chosen }) => {
            match crate::finality::admission(admit, length) {
                Ok(()) => (reader, decoding, chosen),
                Err(error) => {
                    return Err(failing(error, reader, &mut |closing: file::raw::paged::Pages<
                        '_,
                    >| {
                        counted(stats, &file, closing.reads())
                    }));
                }
            }
        }
        None => {
            let pin = record.held(chain, kind);
            let found = pin.region()?;
            let bytes = pin.region_bytes(&found.0)?;
            let sum = bytes.checked_add(length).and_then(|bytes| bytes.checked_add(READ_ROW_BYTES));
            let retained = sum.ok_or(StoreError::SizeOverflow)?;
            crate::finality::admission(admit, retained)?;
            let reader = pin.into_region(&found.0, found.1, bytes)?;
            (reader, file::raw::paged::Decoding::default(), None)
        }
    };
    let result = read_version(&mut reader, &mut decoding, chosen, answering, written, point, admit);
    let recorded = counted(stats, &file, reader.reads());
    result.and_then(|row| recorded.map(|()| row))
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
    crate::finality::admission(admit, point.key.len())?;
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
    crate::finality::admission(admit, bytes)?;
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
    let (child, _) = storage(entry, key);
    let branch = published.branch_at(*clipped.end());
    if let Some(place) = branch.get(Trie::of(child), key) {
        let open_start = facts.view.applied.saturating_add(1).max(*clipped.start());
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

/// One pending key version awaiting resolution from a closed range file or snapshot.
struct PendingKey {
    slot: usize,
    key: Vec<u8>,
    block: u32,
    below: u32,
    boundary: Option<u32>,
    snapshot: Option<u32>,
    history_ranges: Vec<u8>,
    best: Option<(u32, file::Row)>,
}

/// One pending key version awaiting resolution from an unapplied indexed segment.
struct PendingIndexed {
    slot: usize,
    key: Vec<u8>,
    block: u32,
    boundary: Option<u32>,
    snapshot: Option<u32>,
    place: crate::state::index::KeyLocation,
}

/// Groups pending work across one batch of key lookups, opening at most one file reader at a time.
#[derive(Default)]
struct PendingBatch {
    indexed: BTreeMap<u32, Vec<PendingIndexed>>,
    ranges: BTreeMap<u32, Vec<PendingKey>>,
    snapshots: BTreeMap<u32, Vec<PendingKey>>,
}

impl PendingBatch {
    fn resolve(
        mut self,
        core: &Core,
        catalogue: &crate::store::Catalogue,
        entry: &Entry,
        resolved: &mut [Option<file::Row>],
        admit: &mut shukuzo_core::memory::Charge,
        stats: &mut Reads,
    ) -> Result<(), StoreError> {
        resolve_pending_indexed(
            core,
            catalogue,
            entry,
            self.indexed,
            &mut self.snapshots,
            resolved,
            admit,
            stats,
        )?;
        resolve_pending_ranges(
            core,
            catalogue,
            entry,
            self.ranges,
            &mut self.snapshots,
            resolved,
            admit,
            stats,
        )?;
        resolve_pending_snapshots(core, catalogue, entry, self.snapshots, resolved, admit, stats)
    }
}

/// Reads each `(key, block)` pair of `entry` in this publication, looking up each distinct key's
/// flat row once and opening at most one file reader at a time across the batch.
pub(crate) fn pairs(
    core: &Core,
    published: &Committed,
    entry: &Entry,
    pairs: &[(Option<&[u8]>, u32)],
    provenance: Provenance,
    admit: &mut shukuzo_core::memory::Charge,
) -> Result<(Vec<Option<file::Row>>, Reads), StoreError> {
    if pairs.is_empty() {
        return Ok((Vec::new(), Vec::new()));
    }
    let mut workspace = admit.split(0);
    workspace.grow(crate::availability::tree_bytes::<(&[u8], Vec<(usize, u32)>)>(pairs.len())?)?;
    workspace.grow(crate::availability::tree_bytes::<(u32, Vec<PendingKey>)>(pairs.len())?)?;
    workspace.grow(pairs.len() * (2 * size_of::<PendingKey>() + 2 * size_of::<(usize, u32)>()))?;
    let mut by_key: BTreeMap<&[u8], Vec<(usize, u32)>> = BTreeMap::new();
    for (slot, &(key, block)) in pairs.iter().enumerate() {
        crate::import::check_batch(admit, slot)?;
        if let Some(key) = key {
            workspace.grow(key.len())?;
            push_grouped(&mut by_key, key, (slot, block));
        }
    }
    let mut resolved = Vec::new();
    admit.reserve(&mut resolved, pairs.len())?;
    resolved.resize_with(pairs.len(), || None);
    let mut pending = PendingBatch::default();
    let mut stats = Reads::new();
    let mut scratch = admit.split(0);
    let mut position = 0;
    for (key, requests) in by_key {
        let mut flat_loaded = FlatCache::Unloaded;
        for (slot, block) in requests {
            crate::import::check_batch(admit, position)?;
            position += 1;
            classify_pair(
                core,
                published,
                entry,
                key,
                block,
                slot,
                provenance,
                &mut flat_loaded,
                &mut resolved,
                &mut pending,
                admit,
                &mut scratch,
            )?;
        }
    }
    drop(scratch);
    pending.resolve(
        core,
        &published.published.catalogue,
        entry,
        &mut resolved,
        admit,
        &mut stats,
    )?;
    Ok((resolved, stats))
}

fn push_grouped<K: Ord, V>(map: &mut BTreeMap<K, Vec<V>>, key: K, value: V) {
    match map.entry(key) {
        std::collections::btree_map::Entry::Vacant(slot) => {
            let _ = slot.insert(vec![value]);
        }
        std::collections::btree_map::Entry::Occupied(mut slot) => slot.get_mut().push(value),
    }
}

enum FlatCache {
    Unloaded,
    Absent,
    Found(Box<crate::state::flat::Found>),
}

#[expect(
    clippy::too_many_arguments,
    reason = "classification updates the shared output, pending buckets and lazy flat cache"
)]
fn classify_pair(
    core: &Core,
    published: &Committed,
    entry: &Entry,
    key: &[u8],
    block: u32,
    slot: usize,
    provenance: Provenance,
    flat_loaded: &mut FlatCache,
    resolved: &mut [Option<file::Row>],
    pending: &mut PendingBatch,
    admit: &mut shukuzo_core::memory::Charge,
    scratch: &mut shukuzo_core::memory::Charge,
) -> Result<(), StoreError> {
    let facts = &published.published;
    let (child, _) = storage(entry, key);
    let branch = published.branch_at(block);
    if let Some(place) = branch.get(Trie::of(child), key) {
        let value = crate::generation::value(branch.changes(place), place.item());
        if value.is_some() {
            let row = flat_row(key, place.number(), value.as_ref(), admit)?;
            if let Some(target) = resolved.get_mut(slot) {
                *target = Some(row);
            }
        }
        return Ok(());
    }
    let blocks_per_file = core.chain.blocks_per_file();
    let seed = Seed::state(facts, entry, block, provenance);
    let (boundary, snapshot_file) = seed.source(facts, &facts.catalogue, entry);
    let snapshot = snapshot_file.map(|file| file.key.1);
    if let Some(place) = latest_indexed_place(facts, entry, key, block, boundary, blocks_per_file) {
        push_grouped(
            &mut pending.indexed,
            place.segment,
            PendingIndexed { slot, key: Vec::from(key), block, boundary, snapshot, place },
        );
        return Ok(());
    }
    if crate::state::kept::holding::flat_available(facts, block) {
        let found = load_flat(published, entry, key, flat_loaded, scratch)?;
        if let Some(found) = found
            && let Some(value) = found.value()
        {
            let written = match provenance {
                Provenance::Reported => found.history().block,
                Provenance::Applied => facts.view.applied,
            };
            let row = flat_row(key, written, Some(&value), admit)?;
            if let Some(target) = resolved.get_mut(slot) {
                *target = Some(row);
            }
        }
        return Ok(());
    }
    if boundary.is_some_and(|at| at >= block) {
        queue_snapshot_pending(pending, snapshot, slot, Vec::from(key), block, boundary);
        return Ok(());
    }
    let found = load_flat(published, entry, key, flat_loaded, scratch)?;
    queue_from_flat(
        found,
        key,
        block,
        slot,
        boundary,
        snapshot,
        blocks_per_file,
        resolved,
        pending,
        admit,
    )
}

fn queue_snapshot_pending(
    pending: &mut PendingBatch,
    snapshot: Option<u32>,
    slot: usize,
    key: Vec<u8>,
    block: u32,
    boundary: Option<u32>,
) {
    if let Some(snap) = snapshot {
        push_grouped(
            &mut pending.snapshots,
            snap,
            PendingKey {
                slot,
                key,
                block,
                below: block,
                boundary,
                snapshot,
                history_ranges: Vec::new(),
                best: None,
            },
        );
    }
}

fn load_flat<'loaded>(
    published: &Committed,
    entry: &Entry,
    key: &[u8],
    cache: &'loaded mut FlatCache,
    scratch: &mut shukuzo_core::memory::Charge,
) -> Result<Option<&'loaded crate::state::flat::Found>, StoreError> {
    if matches!(cache, FlatCache::Unloaded) {
        *cache = match flat::<crate::state::flat::Found>(
            published,
            &EntryKey { entry, key },
            scratch,
        )? {
            Some(found) => FlatCache::Found(Box::new(found)),
            None => FlatCache::Absent,
        };
    }
    Ok(match &*cache {
        FlatCache::Found(found) => Some(found.as_ref()),
        FlatCache::Unloaded | FlatCache::Absent => None,
    })
}

fn latest_indexed_place(
    facts: &Published,
    entry: &Entry,
    key: &[u8],
    block: u32,
    boundary: Option<u32>,
    blocks_per_file: u32,
) -> Option<crate::state::index::KeyLocation> {
    let lowest = facts.indexes.keys().next().copied()?;
    let mut next = Some(block / blocks_per_file * blocks_per_file).filter(|first| lowest <= *first);
    // Bound: each pass steps down by at least one file range toward `lowest`.
    while let Some(first) = next {
        next = first.checked_sub(blocks_per_file).filter(|lower| lowest <= *lower);
        let Some(index) = facts.indexes.get(&first) else {
            next = facts.indexes.iter().rev().find(|(at, _)| **at < first).map(|(at, _)| *at);
            continue;
        };
        if boundary.is_some_and(|at| index.blocks().1 <= at) {
            break;
        }
        if let Some(place) = index.place(entry, key, block) {
            return Some(*place);
        }
    }
    None
}

#[expect(
    clippy::too_many_arguments,
    reason = "queues one key from its flat row into the resolved output or range buckets"
)]
fn queue_from_flat(
    found: Option<&crate::state::flat::Found>,
    key: &[u8],
    block: u32,
    slot: usize,
    boundary: Option<u32>,
    snapshot: Option<u32>,
    blocks_per_file: u32,
    resolved: &mut [Option<file::Row>],
    pending: &mut PendingBatch,
    admit: &mut shukuzo_core::memory::Charge,
) -> Result<(), StoreError> {
    let Some(found) = found else { return Ok(()) };
    let history = found.history();
    if history.block <= block {
        let Some(value) = found.value() else { return Ok(()) };
        let written = history.block;
        let seeded = snapshot.filter(|at| *at >= written);
        let written_at = match seeded {
            Some(at) => at,
            None => written,
        };
        let row = flat_row(key, written_at, Some(&value), admit)?;
        let row = if seeded.is_some() { row.seed() } else { row };
        if let Some(target) = resolved.get_mut(slot) {
            *target = Some(row);
        }
        return Ok(());
    }
    admit.grow(history.ranges.len())?;
    queue_historical_history(
        &history,
        key,
        block,
        slot,
        boundary,
        snapshot,
        blocks_per_file,
        pending,
    );
    Ok(())
}

#[expect(
    clippy::too_many_arguments,
    reason = "routes a key written after the target block to its highest range or snapshot"
)]
fn queue_historical_history(
    history: &crate::state::flat::History<'_>,
    key: &[u8],
    block: u32,
    slot: usize,
    boundary: Option<u32>,
    snapshot: Option<u32>,
    blocks_per_file: u32,
    pending: &mut PendingBatch,
) {
    let target = history.latest(block / blocks_per_file);
    let item = PendingKey {
        slot,
        key: Vec::from(key),
        block,
        below: block,
        boundary,
        snapshot,
        history_ranges: Vec::from(history.ranges),
        best: None,
    };
    if let Some(range) = target
        && boundary.is_none_or(|bound| bound / blocks_per_file <= range)
    {
        push_grouped(&mut pending.ranges, range, item);
    } else if let Some(snap) = snapshot {
        push_grouped(&mut pending.snapshots, snap, item);
    }
}

#[expect(
    clippy::too_many_arguments,
    reason = "resolves one segment at a time and records per-file counters"
)]
fn resolve_pending_indexed(
    core: &Core,
    catalogue: &crate::store::Catalogue,
    entry: &Entry,
    by_segment: BTreeMap<u32, Vec<PendingIndexed>>,
    by_snapshot: &mut BTreeMap<u32, Vec<PendingKey>>,
    resolved: &mut [Option<file::Row>],
    admit: &mut shukuzo_core::memory::Charge,
    stats: &mut Reads,
) -> Result<(), StoreError> {
    let chain = core.chain.genesis_hash();
    for (segment, items) in by_segment {
        crate::import::check(admit)?;
        let key_id = (Kind::Storage(Storage::Changes(entry.clone())), segment);
        let Some(((kind, _), kept)) = catalogue.row(&key_id) else {
            return Err(StoreError::MissingSegment { block: segment });
        };
        let pin = kept.held(&chain, kind);
        let (region, opening) = pin.region()?;
        let bytes = pin.region_bytes(&region)?;
        let mut reader_charge = admit.split(0);
        crate::finality::admission(&mut reader_charge, bytes)?;
        let mut reader = pin.into_region(&region, opening, bytes)?;
        let mut decoding = file::raw::paged::Decoding::default();
        for item in items {
            let chosen = indexed_version(&mut reader, &mut decoding, &item.place, item.block)?;
            if item.boundary.is_some_and(|bound| chosen.block() <= bound) {
                queue_indexed_snapshot(by_snapshot, item);
                continue;
            }
            let row = decode_selected_row(&mut reader, &mut decoding, &item.key, &chosen, admit)?;
            if row.payload() != [0]
                && let Some(target) = resolved.get_mut(item.slot)
            {
                *target = Some(row);
            }
        }
        admit.grow(size_of::<FileReads>())?;
        counted(&mut Some(stats), &kept.record().file, reader.reads())?;
    }
    Ok(())
}

fn queue_indexed_snapshot(by_snapshot: &mut BTreeMap<u32, Vec<PendingKey>>, item: PendingIndexed) {
    if let Some(snap) = item.snapshot {
        push_grouped(
            by_snapshot,
            snap,
            PendingKey {
                slot: item.slot,
                key: item.key,
                block: item.block,
                below: item.block,
                boundary: item.boundary,
                snapshot: item.snapshot,
                history_ranges: Vec::new(),
                best: None,
            },
        );
    }
}

#[expect(
    clippy::too_many_arguments,
    reason = "resolves closed ranges one file at a time and steps straddling keys to earlier ranges"
)]
fn resolve_pending_ranges(
    core: &Core,
    catalogue: &crate::store::Catalogue,
    entry: &Entry,
    mut by_range: BTreeMap<u32, Vec<PendingKey>>,
    by_snapshot: &mut BTreeMap<u32, Vec<PendingKey>>,
    resolved: &mut [Option<file::Row>],
    admit: &mut shukuzo_core::memory::Charge,
    stats: &mut Reads,
) -> Result<(), StoreError> {
    let blocks_per_file = core.chain.blocks_per_file();
    // Bound: each pass pops the highest pending file range and only requeues strictly lower ranges.
    while let Some((range, mut items)) = by_range.pop_last() {
        crate::import::check(admit)?;
        scan_range_files(core, catalogue, entry, range, &mut items, admit, stats)?;
        for item in items {
            settle_range_item(item, range, blocks_per_file, &mut by_range, by_snapshot, resolved)?;
        }
    }
    Ok(())
}

fn settle_range_item(
    mut item: PendingKey,
    range: u32,
    blocks_per_file: u32,
    by_range: &mut BTreeMap<u32, Vec<PendingKey>>,
    by_snapshot: &mut BTreeMap<u32, Vec<PendingKey>>,
    resolved: &mut [Option<file::Row>],
) -> Result<(), StoreError> {
    if let Some((written, row)) = item.best.take() {
        if item.boundary.is_some_and(|bound| written <= bound) {
            if let Some(snap) = item.snapshot {
                push_grouped(by_snapshot, snap, item);
            }
        } else if row.payload() != [0]
            && let Some(target) = resolved.get_mut(item.slot)
        {
            *target = Some(row);
        }
        return Ok(());
    }
    if u64::from(range + 1) * u64::from(blocks_per_file) <= u64::from(item.below) + 1 {
        if item.boundary.is_some_and(|bound| bound >= range * blocks_per_file) {
            if let Some(snap) = item.snapshot {
                push_grouped(by_snapshot, snap, item);
            }
            return Ok(());
        }
        return Err(StoreError::MissingVersion { block: range });
    }
    let history = crate::state::flat::History { block: 0, ranges: item.history_ranges.as_slice() };
    let previous = range.checked_sub(1).and_then(|before| history.latest(before));
    if let Some(earlier) = previous
        && item.boundary.is_none_or(|bound| bound / blocks_per_file <= earlier)
    {
        push_grouped(by_range, earlier, item);
    } else if let Some(snap) = item.snapshot {
        push_grouped(by_snapshot, snap, item);
    }
    Ok(())
}

fn scan_range_files(
    core: &Core,
    catalogue: &crate::store::Catalogue,
    entry: &Entry,
    range: u32,
    items: &mut [PendingKey],
    admit: &mut shukuzo_core::memory::Charge,
    stats: &mut Reads,
) -> Result<(), StoreError> {
    let chain = core.chain.genesis_hash();
    for file in sources(catalogue, entry, range).rev() {
        crate::import::check(admit)?;
        let ((kind, from), kept) = file.row();
        let file_end = *kept.record().range.blocks().end();
        let wanted = items.iter().any(|item| {
            *from <= item.below
                && item.best.as_ref().is_none_or(|(best_block, _)| file_end > *best_block)
        });
        if !wanted {
            continue;
        }
        let found;
        let (region, opening) = match file.region() {
            Some(region) => (&**region, file::raw::Reads::default()),
            None => {
                found = file.find(&chain)?;
                (&*found.0, found.1)
            }
        };
        let matching = items.iter().any(|item| {
            *from <= item.below
                && item.best.as_ref().is_none_or(|(best_block, _)| file_end > *best_block)
                && !region.excludes(&item.key)
        });
        if !matching {
            admit.grow(size_of::<FileReads>())?;
            counted(&mut Some(stats), &kept.record().file, &opening)?;
            continue;
        }
        let pin = kept.held(&chain, kind);
        let bytes = pin.region_bytes(region)?;
        let mut reader_charge = admit.split(0);
        crate::finality::admission(&mut reader_charge, bytes)?;
        let mut reader = pin.into_region(region, opening, bytes)?;
        let mut decoding = file::raw::paged::Decoding::default();
        for item in items.iter_mut() {
            if *from > item.below
                || item.best.as_ref().is_some_and(|(best_block, _)| file_end <= *best_block)
                || region.excludes(&item.key)
            {
                continue;
            }
            if let Some(chosen) = reader.select(&mut decoding, &item.key, item.below)?
                && item.best.as_ref().is_none_or(|(best_block, _)| chosen.block() > *best_block)
            {
                let written = chosen.block();
                let row =
                    decode_selected_row(&mut reader, &mut decoding, &item.key, &chosen, admit)?;
                item.best = Some((written, row));
            }
        }
        admit.grow(size_of::<FileReads>())?;
        counted(&mut Some(stats), &kept.record().file, reader.reads())?;
    }
    Ok(())
}

fn resolve_pending_snapshots(
    core: &Core,
    catalogue: &crate::store::Catalogue,
    entry: &Entry,
    by_snapshot: BTreeMap<u32, Vec<PendingKey>>,
    resolved: &mut [Option<file::Row>],
    admit: &mut shukuzo_core::memory::Charge,
    stats: &mut Reads,
) -> Result<(), StoreError> {
    let chain = core.chain.genesis_hash();
    for (snap_block, items) in by_snapshot {
        crate::import::check(admit)?;
        let Some(Catalogued { key: (kind, _), held }) =
            crate::import::history::exact_snapshot(catalogue, entry, snap_block)
        else {
            continue;
        };
        let pin = held.held(&chain, kind);
        let (region, opening) = pin.region()?;
        let bytes = pin.region_bytes(&region)?;
        let mut reader_charge = admit.split(0);
        crate::finality::admission(&mut reader_charge, bytes)?;
        let mut reader = pin.into_region(&region, opening, bytes)?;
        let mut decoding = file::raw::paged::Decoding::default();
        for item in items {
            if region.excludes(&item.key) {
                continue;
            }
            let Some(chosen) = reader.select(&mut decoding, &item.key, item.block)? else {
                continue;
            };
            let row =
                decode_selected_row(&mut reader, &mut decoding, &item.key, &chosen, admit)?.seed();
            if row.payload() != [0]
                && let Some(target) = resolved.get_mut(item.slot)
            {
                *target = Some(row);
            }
        }
        admit.grow(size_of::<FileReads>())?;
        counted(&mut Some(stats), &held.record().file, reader.reads())?;
    }
    Ok(())
}

fn decode_selected_row(
    reader: &mut file::raw::paged::Pages<'_>,
    decoding: &mut file::raw::paged::Decoding,
    key: &[u8],
    chosen: &file::raw::paged::Selected,
    admit: &mut shukuzo_core::memory::Charge,
) -> Result<file::Row, StoreError> {
    let bytes = key.len().checked_add(chosen.payload()).ok_or(StoreError::SizeOverflow)?;
    crate::finality::admission(admit, bytes)?;
    reader.row::<file::Row>(decoding, key, chosen, bytes)
}

/// Whether `block` lies in historical applied state whose flat tables hold every candidate key
/// (`head` and `graves`) so an `AsOf` scan resolves in bounded batches opening one file at a time.
fn can_use_historical_flat(facts: &Published, block: u32) -> bool {
    !crate::state::kept::holding::flat_available(facts, block)
        && block <= facts.view.applied
        && facts.complete.is_some_and(|first| first <= block)
}

const _: () = assert!(
    size_of::<HistoricalRows>() <= 256,
    "boxed historical row cursor stays small on the heap"
);

struct HistoricalRows {
    core: Arc<Core>,
    published: Arc<Committed>,
    entry: Entry,
    block: u32,
    prefix: Vec<u8>,
    from: Bound<Vec<u8>>,
    limit: Limit,
    provenance: Provenance,
    seed: Seed,
    admit: shukuzo_core::memory::Charge,
    ended: bool,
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
    prefix: Vec<u8>,
    after: Option<&[u8]>,
    max_rows: usize,
    max_bytes: usize,
    provenance: Provenance,
    mut admit: shukuzo_core::memory::Charge,
) -> Result<Rows<file::Row>, StoreError> {
    if max_rows == 0 || max_bytes == 0 {
        return Err(StoreError::InvalidRange);
    }
    if matches!(entry, Entry::Extrinsics | Entry::Index(_)) {
        return Err(StoreError::InvalidSource);
    }
    if let Entry::Main(wanted) = &entry
        && !prefix.starts_with(wanted.bytes())
    {
        return Err(StoreError::InvalidPrefix);
    }
    let hold = crate::store::Hold::Read(core.lease(block));
    let seed = Seed::state(&published.published, &entry, block, provenance);
    let limit = Limit { rows: max_rows, bytes: max_bytes };
    let chain = core.chain.genesis_hash();
    let from = match after {
        Some(key) => Bound::Excluded(Vec::from(key)),
        None => Bound::Unbounded,
    };
    let historical = if can_use_historical_flat(&published.published, block) {
        Some(Box::new(HistoricalRows {
            core: Arc::clone(&core),
            published: Arc::clone(&published),
            entry: entry.clone(),
            block,
            prefix: prefix.clone(),
            from: from.clone(),
            limit,
            provenance,
            seed,
            admit: admit.split(0),
            ended: false,
        }))
    } else {
        None
    };
    let publication = Arc::new(crate::state::kept::Publication::new(&core, published));
    let mut rows = Rows::from_seed(
        core,
        &chain,
        Request { entry, block, prefix, limit, provenance, admit },
        hold,
        publication,
        seed,
    );
    if let Some(key) = after {
        rows.seek(&Bound::Excluded(key), &Bound::Unbounded)?;
    }
    rows.historical = historical;
    Ok(rows)
}

enum FlatCandidate {
    Head { key: Vec<u8>, hashed: bool, inline: Option<Vec<u8>>, written: u32, ranges: Vec<u8> },
    Grave { key: Vec<u8>, written: u32, ranges: Vec<u8> },
}

impl FlatCandidate {
    fn key(&self) -> &[u8] {
        match self {
            Self::Head { key, hashed: _, inline: _, written: _, ranges: _ }
            | Self::Grave { key, written: _, ranges: _ } => key.as_slice(),
        }
    }
}

struct LiveHead<'head> {
    key: &'head [u8],
    hashed: bool,
    inline: Option<&'head [u8]>,
    written: u32,
}

impl HistoricalRows {
    fn next_storage<R: StorageRow>(
        &mut self,
        hold: &crate::store::Hold,
    ) -> Option<(Result<Vec<R>, StoreError>, Reads)> {
        let (rows, reads) = self.next_batch(hold)?;
        let converted = match rows {
            Ok(rows) => convert_rows(rows),
            Err(error) => Err(error),
        };
        Some((converted, reads))
    }

    fn next_batch(
        &mut self,
        hold: &crate::store::Hold,
    ) -> Option<(Result<Vec<file::Row>, StoreError>, Reads)> {
        if self.ended {
            return None;
        }
        let mut stats = Reads::new();
        let result = self.read_batch(hold, &mut stats);
        batch(&mut self.ended, result, stats)
    }

    fn read_batch(
        &mut self,
        hold: &crate::store::Hold,
        stats: &mut Reads,
    ) -> Result<Option<Vec<file::Row>>, StoreError> {
        hold.check(&self.published.published, self.block)?;
        let facts = &self.published.published;
        let (boundary, snapshot_file) = self.seed.source(facts, &facts.catalogue, &self.entry);
        let snapshot = snapshot_file.map(|file| file.key.1);
        let blocks_per_file = self.core.chain.blocks_per_file();
        // Bound: each pass advances `self.from` across finite flat `head` and `graves` keys.
        loop {
            let mut work = self.admit.split(0);
            let (candidates, last_key) = self.collect_candidates(&mut work)?;
            let Some(last) = last_key else { return Ok(None) };
            let mut resolved: Vec<Option<file::Row>> = vec![None; candidates.len()];
            let mut pending = PendingBatch::default();
            for (slot, candidate) in candidates.into_iter().enumerate() {
                self.classify_candidate(
                    candidate,
                    slot,
                    boundary,
                    snapshot,
                    blocks_per_file,
                    &mut resolved,
                    &mut pending,
                    &mut work,
                )?;
            }
            pending.resolve(
                &self.core,
                &facts.catalogue,
                &self.entry,
                &mut resolved,
                &mut work,
                stats,
            )?;
            self.from = Bound::Excluded(last);
            let output: Vec<file::Row> = resolved.into_iter().flatten().collect();
            if !output.is_empty() {
                return Ok(Some(output));
            }
        }
    }

    fn collect_candidates(
        &self,
        admit: &mut shukuzo_core::memory::Charge,
    ) -> Result<(Vec<FlatCandidate>, Option<Vec<u8>>), StoreError> {
        let view = &self.published.published.view;
        let child = match &self.entry {
            Entry::Child(name) => Some(child_prefixed(name.as_ref(), admit)?),
            Entry::Main(_) | Entry::Extrinsics | Entry::Index(_) => None,
        };
        let lower_key = match &self.from {
            Bound::Unbounded => Bound::Included(self.prefix.as_slice()),
            Bound::Included(key) => Bound::Included(key.as_slice()),
            Bound::Excluded(key) => Bound::Excluded(key.as_slice()),
        };
        let mut head_iter = open_head_iter(view, child.as_deref(), &lower_key)?;
        let mut grave_iter = open_grave_iter(view, child.as_deref(), &lower_key)?;
        let mut next_head = next_head_entry(&mut head_iter, child.as_deref(), &self.prefix)?;
        let mut next_grave = next_grave_entry(&mut grave_iter, child.as_deref(), &self.prefix)?;
        let mut candidates = Vec::new();
        let mut last_key = None;
        let mut bytes: usize = 0;
        // Bound: each pass consumes one head or grave key until row or byte limit or exhaustion.
        loop {
            if candidates.len() >= self.limit.rows || bytes >= self.limit.bytes {
                break;
            }
            let Some(candidate) = pop_next_candidate(
                &mut next_head,
                &mut next_grave,
                &mut head_iter,
                &mut grave_iter,
                child.as_deref(),
                &self.prefix,
            )?
            else {
                break;
            };
            let key = candidate.key();
            if matches!(&self.entry, Entry::Main(wanted) if *wanted != Entry::of(key)) {
                last_key = Some(Vec::from(key));
                continue;
            }
            let added = key.len() + size_of::<FlatCandidate>();
            crate::finality::admission(admit, added)?;
            bytes = bytes.saturating_add(added);
            last_key = Some(Vec::from(key));
            candidates.push(candidate);
        }
        Ok((candidates, last_key))
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "classifies one flat candidate into direct live output or pending range buckets"
    )]
    fn classify_candidate(
        &self,
        candidate: FlatCandidate,
        slot: usize,
        boundary: Option<u32>,
        snapshot: Option<u32>,
        blocks_per_file: u32,
        resolved: &mut [Option<file::Row>],
        pending: &mut PendingBatch,
        admit: &mut shukuzo_core::memory::Charge,
    ) -> Result<(), StoreError> {
        let (key, written, ranges) = match candidate {
            FlatCandidate::Head { key, hashed, inline, written, ranges } => {
                if written <= self.block {
                    let live = LiveHead { key: &key, hashed, inline: inline.as_deref(), written };
                    let row = self.resolve_live_head(&live, snapshot, admit)?;
                    if let Some(target) = resolved.get_mut(slot) {
                        *target = Some(row);
                    }
                    return Ok(());
                }
                (key, written, ranges)
            }
            FlatCandidate::Grave { key, written, ranges } => {
                if written <= self.block {
                    return Ok(());
                }
                (key, written, ranges)
            }
        };
        if boundary.is_some_and(|at| at >= self.block) {
            queue_snapshot_pending(pending, snapshot, slot, key, self.block, boundary);
            return Ok(());
        }
        let history = crate::state::flat::History { block: written, ranges: ranges.as_slice() };
        queue_historical_history(
            &history,
            &key,
            self.block,
            slot,
            boundary,
            snapshot,
            blocks_per_file,
            pending,
        );
        Ok(())
    }

    fn resolve_live_head(
        &self,
        live: &LiveHead<'_>,
        snapshot: Option<u32>,
        admit: &mut shukuzo_core::memory::Charge,
    ) -> Result<file::Row, StoreError> {
        let view = &self.published.published.view;
        let value_guard;
        let value_bytes = match live.inline {
            Some(bytes) => bytes,
            None => {
                value_guard = read_long_value(view, &self.entry, live.key, admit)?;
                value_guard.value()
            }
        };
        let value = StorageBytes { hashed: live.hashed, bytes: value_bytes };
        let seeded = snapshot.filter(|at| *at >= live.written);
        let report_block = match seeded {
            Some(at) => at,
            None => match self.provenance {
                Provenance::Reported => live.written,
                Provenance::Applied => view.applied,
            },
        };
        let row = flat_row(live.key, report_block, Some(&value), admit)?;
        Ok(if seeded.is_some() { row.seed() } else { row })
    }
}

fn convert_rows<R: StorageRow>(rows: Vec<file::Row>) -> Result<Vec<R>, StoreError> {
    let mut converted = Vec::with_capacity(rows.len());
    for row in rows {
        let seeded = row.write_block().is_none();
        let stored = R::filled(row.key(), row.block, row.payload().len(), usize::MAX, |target| {
            target.extend_from_slice(row.payload());
            Ok(())
        })?;
        converted.push(if seeded { stored.seed() } else { stored });
    }
    Ok(converted)
}

fn pop_next_candidate(
    next_head: &mut Option<FlatCandidate>,
    next_grave: &mut Option<FlatCandidate>,
    head_iter: &mut HeadIter,
    grave_iter: &mut GraveIter,
    child: Option<&[u8]>,
    prefix: &[u8],
) -> Result<Option<FlatCandidate>, StoreError> {
    let take_head = match (next_head.as_ref(), next_grave.as_ref()) {
        (Some(head), Some(grave)) => match head.key().cmp(grave.key()) {
            Ordering::Less => Some(true),
            Ordering::Greater => Some(false),
            Ordering::Equal => {
                *next_grave = next_grave_entry(grave_iter, child, prefix)?;
                Some(true)
            }
        },
        (Some(_), None) => Some(true),
        (None, Some(_)) => Some(false),
        (None, None) => None,
    };
    match take_head {
        Some(true) => {
            let taken = next_head.take();
            *next_head = next_head_entry(head_iter, child, prefix)?;
            Ok(taken)
        }
        Some(false) => {
            let taken = next_grave.take();
            *next_grave = next_grave_entry(grave_iter, child, prefix)?;
            Ok(taken)
        }
        None => Ok(None),
    }
}

type HeadIter = Either<
    FlatRange<crate::state::flat::Row<'static>>,
    ChildRange<crate::state::flat::Row<'static>>,
>;

type GraveIter = Either<
    FlatRange<crate::state::flat::History<'static>>,
    ChildRange<crate::state::flat::History<'static>>,
>;

fn open_head_iter(
    view: &crate::store::view::View,
    child: Option<&[u8]>,
    lower: &Bound<&[u8]>,
) -> Result<HeadIter, StoreError> {
    match child {
        None => Ok(Either::Left(view.head()?.range::<&[u8]>((*lower, Bound::Unbounded))?)),
        Some(child) => Ok(Either::Right(
            view.child_head()?.range(((*lower).map(|key| (child, key)), Bound::Unbounded))?,
        )),
    }
}

fn open_grave_iter(
    view: &crate::store::view::View,
    child: Option<&[u8]>,
    lower: &Bound<&[u8]>,
) -> Result<GraveIter, StoreError> {
    match child {
        None => Ok(Either::Left(view.graves()?.range::<&[u8]>((*lower, Bound::Unbounded))?)),
        Some(child) => Ok(Either::Right(
            view.child_graves()?.range(((*lower).map(|key| (child, key)), Bound::Unbounded))?,
        )),
    }
}

fn next_head_entry(
    iter: &mut HeadIter,
    child: Option<&[u8]>,
    prefix: &[u8],
) -> Result<Option<FlatCandidate>, StoreError> {
    let pair = match iter {
        Either::Left(rows) => match rows.next().transpose()? {
            Some((key, row)) => (Vec::from(key.value()), row),
            None => return Ok(None),
        },
        Either::Right(rows) => match rows.next().transpose()? {
            Some((key, row)) if Some(key.value().0) == child => (Vec::from(key.value().1), row),
            Some(_) | None => return Ok(None),
        },
    };
    if !pair.0.starts_with(prefix) {
        return Ok(None);
    }
    let row = pair.1.value();
    let inline = match row.held {
        crate::state::flat::Held::Inline(bytes) => Some(Vec::from(bytes)),
        crate::state::flat::Held::Out(_) => None,
    };
    Ok(Some(FlatCandidate::Head {
        key: pair.0,
        hashed: row.hashed,
        inline,
        written: row.history.block,
        ranges: Vec::from(row.history.ranges),
    }))
}

fn next_grave_entry(
    iter: &mut GraveIter,
    child: Option<&[u8]>,
    prefix: &[u8],
) -> Result<Option<FlatCandidate>, StoreError> {
    let pair = match iter {
        Either::Left(rows) => match rows.next().transpose()? {
            Some((key, grave)) => (Vec::from(key.value()), grave),
            None => return Ok(None),
        },
        Either::Right(rows) => match rows.next().transpose()? {
            Some((key, grave)) if Some(key.value().0) == child => (Vec::from(key.value().1), grave),
            Some(_) | None => return Ok(None),
        },
    };
    if !pair.0.starts_with(prefix) {
        return Ok(None);
    }
    let grave = pair.1.value();
    Ok(Some(FlatCandidate::Grave {
        key: pair.0,
        written: grave.block,
        ranges: Vec::from(grave.ranges),
    }))
}

fn read_long_value(
    view: &crate::store::view::View,
    entry: &Entry,
    key: &[u8],
    admit: &mut shukuzo_core::memory::Charge,
) -> Result<redb::AccessGuard<'static, &'static [u8]>, StoreError> {
    let found = match entry {
        Entry::Main(_) => view.values()?.get(key)?,
        Entry::Child(name) => {
            let prefixed = child_prefixed(name.as_ref(), admit)?;
            view.child_values()?.get((prefixed.as_slice(), key))?
        }
        Entry::Extrinsics | Entry::Index(_) => {
            unreachable!("as-of rows read only main and child storage entries")
        }
    };
    found.ok_or(StoreError::MissingRecord)
}

#[cfg(test)]
pub(crate) mod tests {
    /// Exact logical point: select the version from history, then decode only its payload. At the
    /// flat state's block or later, the key's flat row answers with the block that wrote it.
    #[expect(
        clippy::too_many_arguments,
        reason = "one synchronous point borrows its block facts, provenance choice and import"
    )]
    pub(crate) fn exact(
        core: &Arc<Core>,
        chain: &H256,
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
        let seed = Seed::state(&published.published, entry, block, provenance);
        exact_in(core, published, chain, entry, key, block, (provenance, seed), admit)
    }

    use core::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use std::collections::BTreeSet;

    use frame_decode::storage;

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
                    prefix: vec![7; 32],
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
                    prefix: vec![7; 32],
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
                prefix: vec![7; 32],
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
                prefix: prefix.to_vec(),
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
        let mut output = tempfile::NamedTempFile::new_in(&store.core().directory).unwrap();
        let claim =
            crate::tests::write_file(output.as_file_mut(), (&store, &kind, &range), &rows, 8 << 20)
                .unwrap();
        let _ = output.persist(store.core().directory.join(claim.file.name())).unwrap();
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
                        &store.chain().genesis_hash(),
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
                let mut output = tempfile::NamedTempFile::new_in(&store.core().directory).unwrap();
                let claim = crate::tests::write_file(
                    output.as_file_mut(),
                    (&store, &kind, &range),
                    rows,
                    8 << 20,
                )
                .unwrap();
                let _ = output.persist(store.core().directory.join(claim.file.name())).unwrap();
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
                            store.core().cache.clear();
                        }

                        let (row, reads) = exact(
                            store.core(),
                            &store.chain().genesis_hash(),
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
                        assert_eq!(
                            row.as_ref().map(|row| row.block),
                            expected.map(|row| row.0),
                            "{block}, {key}"
                        );
                        assert_eq!(
                            row.as_ref().map(|row| file::storage(row.payload())
                                .unwrap()
                                .map(|value| value.bytes)),
                            expected.map(|row| row.1),
                            "{block}, {key}"
                        );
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

    /// A block in a closed range reads the held changes files of its range, and none once the
    /// catalogue no longer holds them.
    #[test]
    fn ranged_points_read_only_held_files() {
        let base = 8_867_840;
        {
            let directory = shukuzo_test_utils::directory::scratch();
            let store = crate::store::tests::open(
                directory.path(),
                &[shukuzo_test_support::spec::small_genesis()],
            );
            let keys = [0, 1, 2].map(|suffix| [&[9; 32][..], &[suffix]].concat());
            let entry = Entry::Main(Entry::of(&keys[0]).into_owned());
            let (kind, from) = (Kind::Storage(Storage::Changes(entry.clone())), base + 2);
            let range = file::Range::Changes(base + 2..=base + 4);
            let rows: Vec<_> = [(0, base + 3), (2, base + 2)]
                .into_iter()
                .map(|(key, block)| {
                    let value = Some(StorageBytes::inline(b"held".as_slice()));
                    file::raw::storage(&keys[key], block, value, 1024).unwrap()
                })
                .collect();
            let mut output = tempfile::NamedTempFile::new_in(&store.core().directory).unwrap();
            let claim = crate::tests::write_file(
                output.as_file_mut(),
                (&store, &kind, &range),
                &rows,
                8 << 20,
            )
            .unwrap();
            let _ = output.persist(store.core().directory.join(claim.file.name())).unwrap();
            let mut published = store.core().facts();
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
            let write = store.core().state.begin_write().unwrap();
            crate::close::tests::drained_rows(
                &store,
                &write,
                &published,
                &Storage::Changes(entry.clone()),
                from,
            )
            .unwrap();
            commit_rows(&store, write, &mut published);
            commit_files(&store, store.core().db.begin_write().unwrap(), published.clone());
            for (key, block) in [(0, base + 3), (2, base + 2)] {
                let (row, reads) = exact(
                    store.core(),
                    &store.chain().genesis_hash(),
                    &entry,
                    &keys[key],
                    base + 4,
                    &crate::store::Hold::Work(store.core().lease(base + 4)),
                    Provenance::Reported,
                    &mut shukuzo_core::memory::Charge::default(),
                );
                assert_eq!(
                    reads.iter().map(|read| read.file).collect::<Vec<_>>(),
                    [claim.file],
                    "key {key}: the block's range's file holds its version"
                );
                let row = row.unwrap().unwrap();
                assert_eq!(row.block, block);
                assert_eq!(row.key(), keys[key]);
            }
            let earlier = || {
                exact(
                    store.core(),
                    &store.chain().genesis_hash(),
                    &entry,
                    &keys[0],
                    base + 2,
                    &crate::store::Hold::Work(store.core().lease(base + 2)),
                    Provenance::Reported,
                    &mut shukuzo_core::memory::Charge::default(),
                )
            };
            let (row, reads) = earlier();
            assert!(matches!(row, Ok(None)), "{row:?}");
            assert_eq!(
                reads.iter().map(|read| read.file).collect::<Vec<_>>(),
                [claim.file],
                "the held file's page holding the key has no version at the block"
            );
            published.remove(&(kind, from));
            let write = store.core().db.begin_write().unwrap();
            commit_files(&store, write, published);
            let (row, reads) = earlier();
            assert!(matches!(row, Ok(None)), "{row:?}");
            assert_eq!(reads, []);
        }
    }

    const BLOCKS_PER_FILE: u32 = 32;
    /// A row written after the block walks back from the block's range through its ranges,
    /// reading each held changes file from the newest that may hold a version at the block.
    #[test]
    fn earlier_range_versions_select_their_files() {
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
        let mut files = Vec::new();
        for (from, written, value) in
            [(base + 2, base + 3, b"older"), (next + 2, next + 3, b"newer")]
        {
            let range = file::Range::Changes(from..=from + 2);
            let rows =
                [file::raw::storage(&key, written, Some(StorageBytes::inline(value)), 1024)
                    .unwrap()];
            let mut output = tempfile::NamedTempFile::new_in(&store.core().directory).unwrap();
            let claim = crate::tests::write_file(
                output.as_file_mut(),
                (&store, &kind, &range),
                &rows,
                8 << 20,
            )
            .unwrap();
            let _ = output.persist(store.core().directory.join(claim.file.name())).unwrap();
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
            files.push(claim.file);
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
        commit_files(&store, store.core().db.begin_write().unwrap(), published.clone());
        // reason: the block's own range's Keys answer a version at or before it without the row;
        // a miss there gets the row, which names the earlier range.
        for (block, expected, read) in [
            (base + 2, None, vec![0]),
            (base + 3, Some(base + 3), vec![0]),
            (next + 2, Some(base + 3), vec![1, 0]),
            (next + 3, Some(next + 3), vec![1]),
            (next + BLOCKS_PER_FILE + 9, Some(next + 3), Vec::new()),
        ] {
            let (row, reads) = exact(
                store.core(),
                &store.chain().genesis_hash(),
                &entry,
                &key,
                block,
                &crate::store::Hold::Work(store.core().lease(block)),
                Provenance::Reported,
                &mut shukuzo_core::memory::Charge::default(),
            );
            let row = row.unwrap();
            assert_eq!(row.as_ref().map(|row| row.block), expected, "{block}");
            assert_eq!(
                reads.iter().map(|read| read.file).collect::<Vec<_>>(),
                read.into_iter().map(|file| files[file]).collect::<Vec<_>>(),
                "{block}"
            );
        }
        // A row naming a range whose files the catalogue no longer holds disagrees with the
        // catalogue, which is never absence.
        published.remove(&(kind, base + 2));
        let write = store.core().db.begin_write().unwrap();
        commit_files(&store, write, published);

        let (row, _) = exact(
            store.core(),
            &store.chain().genesis_hash(),
            &entry,
            &key,
            next + 2,
            &crate::store::Hold::Work(store.core().lease(next + 2)),
            Provenance::Reported,
            &mut shukuzo_core::memory::Charge::default(),
        );
        assert!(matches!(&row, Err(error) if error.kind() == crate::ErrorKind::Backend), "{row:?}");
    }

    /// Changes files overlapping in one range are read from the latest-starting: an earlier file
    /// is read only where its blocks pass the version a later one chose, and a failing read of it
    /// still reports the chosen file's reads.
    #[test]
    fn overlapping_files_read_only_where_they_pass_the_chosen_version() {
        let base = 8_867_840;
        let directory = shukuzo_test_utils::directory::scratch();
        let store = crate::store::tests::open(
            directory.path(),
            &[shukuzo_test_support::spec::small_genesis()],
        );
        let key = [6; 33];
        let entry = Entry::Main(Entry::of(&key).into_owned());
        let kind = Kind::Storage(Storage::Changes(entry.clone()));
        let mut published = store.core().facts();
        let mut files = Vec::new();
        // The outer file passes the latest file's version; the short file ends before it.
        for (from, end, written) in [
            (base + 1, base + 9, base + 2),
            (base + 2, base + 4, base + 3),
            (base + 5, base + 8, base + 6),
        ] {
            let range = file::Range::Changes(from..=end);
            let rows =
                [file::raw::storage(&key, written, Some(StorageBytes::inline(b"v")), 1024)
                    .unwrap()];
            let mut output = tempfile::NamedTempFile::new_in(&store.core().directory).unwrap();
            let claim = crate::tests::write_file(
                output.as_file_mut(),
                (&store, &kind, &range),
                &rows,
                8 << 20,
            )
            .unwrap();
            let _ = output.persist(store.core().directory.join(claim.file.name())).unwrap();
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
            files.push(claim.file);
        }
        commit_files(&store, store.core().db.begin_write().unwrap(), published.clone());
        let point = || {
            exact(
                store.core(),
                &store.chain().genesis_hash(),
                &entry,
                &key,
                base + 9,
                &crate::store::Hold::Work(store.core().lease(base + 9)),
                Provenance::Reported,
                &mut shukuzo_core::memory::Charge::default(),
            )
        };
        let (row, reads) = point();
        assert_eq!(row.unwrap().map(|row| row.block), Some(base + 6));
        assert_eq!(
            reads.iter().map(|read| read.file).collect::<Vec<_>>(),
            [files[0], files[2]],
            "the outer file loses to the latest; the short file is not read"
        );
        let unwritten = crate::File::import(&mut &b"unwritten outer file"[..]).unwrap();
        published
            .insert(
                store.core(),
                &(kind, base + 1),
                &file::Record {
                    file: unwritten,
                    range: file::Range::Changes(base + 1..=base + 9),
                    crc: 0,
                    writes: file::LogicalWrites::default(),
                },
            )
            .unwrap();
        commit_files(&store, store.core().db.begin_write().unwrap(), published);
        let (row, reads) = point();
        assert_eq!(row.unwrap_err().kind(), crate::ErrorKind::Damaged);
        assert_eq!(
            reads.iter().map(|read| read.file).collect::<Vec<_>>(),
            [files[2]],
            "the chosen file's reads outlive the outer file's failure"
        );
    }

    /// A scan above a snapshot reads the entry's changes files that end after it, each from the
    /// block after it, and the snapshot: a changes file ending at or before the snapshot, whose
    /// versions the snapshot holds, is not read.
    #[test]
    fn scans_above_a_snapshot_read_only_changes_ending_after_it() {
        let directory = shukuzo_test_utils::directory::scratch();
        let store = crate::store::tests::open(
            directory.path(),
            &[shukuzo_test_support::spec::small_genesis()],
        );
        let entry = Entry::Main(Entry::of(&[0x13; 33]).into_owned());
        let other = Entry::Main(Entry::of(&[0x14; 33]).into_owned());
        let mut published = store.core().facts();
        // The outer file ends after the snapshot, the file nested in it before the snapshot.
        let records = [
            (Storage::Snapshot(entry.clone()), file::Range::Snapshot(16)),
            (Storage::Changes(entry.clone()), file::Range::Changes(1..=31)),
            (Storage::Changes(entry.clone()), file::Range::Changes(10..=15)),
            (Storage::Changes(entry.clone()), file::Range::Changes(17..=17)),
            (Storage::Changes(entry.clone()), file::Range::Changes(23..=23)),
            (Storage::Changes(other), file::Range::Changes(17..=17)),
        ];
        for (at, (storage, range)) in records.into_iter().enumerate() {
            let held = crate::File::import(&mut &[at as u8][..]).unwrap();
            let from = *range.blocks().start();
            published
                .insert(
                    store.core(),
                    &(Kind::Storage(storage), from),
                    &file::Record {
                        file: held,
                        range,
                        crc: 0,
                        writes: file::LogicalWrites::default(),
                    },
                )
                .unwrap();
        }
        let snapshot = published
            .catalogue
            .row(&(Kind::Storage(Storage::Snapshot(entry.clone())), 16))
            .map(|(key, held)| Catalogued { key, held });
        let mut sources = Vec::new();
        files(
            &published,
            &entry,
            22,
            snapshot,
            16,
            store.chain().blocks_per_file(),
            |kind, from, _, lower, _| {
                sources.push((kind.clone(), from, lower));
                Ok(())
            },
        )
        .unwrap();
        let changes = Kind::Storage(Storage::Changes(entry.clone()));
        assert_eq!(
            sources,
            [
                (changes.clone(), 1, 17),
                (changes, 17, 17),
                (Kind::Storage(Storage::Snapshot(entry)), 16, 16),
            ]
        );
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
            &store.chain().genesis_hash(),
            &entry,
            b"key",
            1,
            &crate::store::Hold::Work(store.core().lease(1)),
            Provenance::Reported,
            &mut shukuzo_core::memory::Charge::default(),
        );
        assert_eq!(row.unwrap_err().kind(), crate::ErrorKind::Damaged);
        assert!(!store.core().directory.join(file.name()).exists());
    }

    #[test]
    fn native_batches_decode_each_page_once_and_release_admission() {
        for (row_limit, byte_limit, overlap, child) in [
            (1, 32 << 10, false, false),
            (128, 32 << 10, false, false),
            (73, 32 << 10, false, false),
            (73, 32 << 10, true, false),
            (73, 1000, true, false),
            (73, 1000, true, true),
        ] {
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
            let prefix = vec![7; 32];
            let entry = if child {
                Entry::Child(b"child".to_vec().into())
            } else {
                Entry::Main(Entry::of(&prefix).into_owned())
            };
            let mut expected = BTreeMap::new();
            let mut published = store.core().facts();
            let last = if overlap { 2 } else { 1 };
            for block in 1..=last {
                let (kind, range, first, value) = if block == 1 {
                    (
                        Kind::Storage(Storage::Snapshot(entry.clone())),
                        file::Range::Snapshot(1),
                        0,
                        b"older",
                    )
                } else {
                    (
                        Kind::Storage(Storage::Changes(entry.clone())),
                        file::Range::Changes(2..=2),
                        128,
                        b"newer",
                    )
                };
                let rows = (first..first + 256_u16)
                    .map(|index| {
                        let key = [prefix.as_slice(), &index.to_be_bytes()].concat();
                        let row = file::raw::storage(
                            &key,
                            block,
                            Some(StorageBytes::inline(value)),
                            1024,
                        )
                        .unwrap();
                        let _ = expected.insert(key.clone(), row.clone());
                        row
                    })
                    .collect::<Vec<_>>();
                let mut output = tempfile::NamedTempFile::new_in(&store.core().directory).unwrap();
                let claim = crate::tests::write_file(
                    output.as_file_mut(),
                    (&store, &kind, &range),
                    &rows,
                    8 << 20,
                )
                .unwrap();
                let _ = output.persist(store.core().directory.join(claim.file.name())).unwrap();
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
            let reserved = Arc::new(AtomicUsize::new(0));
            let budget = Arc::new(
                shukuzo_core::memory::Budget::with_reservation(512 << 20_u32, {
                    let reserved = Arc::clone(&reserved);
                    move |bytes| {
                        reserved.store(bytes, Ordering::Relaxed);
                        Ok(())
                    }
                })
                .unwrap(),
            );
            let expected = expected.into_values().collect::<Vec<_>>();
            let row_bytes = expected[0].key().len() + expected[0].payload().len();
            let page_rows = row_limit.min(byte_limit / row_bytes);
            for start in [None, Some([prefix.as_slice(), &3_u16.to_be_bytes()].concat())] {
                let admit = budget.charge(0).unwrap();
                let mut cursor = Rows::<file::Row>::new(
                    Arc::clone(store.core()),
                    &store.chain().genesis_hash(),
                    Request {
                        entry: entry.clone(),
                        block: last,
                        prefix: prefix.clone(),
                        limit: Limit { rows: row_limit, bytes: byte_limit },
                        provenance: Provenance::Reported,
                        admit,
                    },
                    crate::store::Hold::Work(store.core().lease(last)),
                    Arc::new(crate::state::kept::Publication::current(store.core())),
                );
                let wanted = match &start {
                    Some(start) => {
                        cursor.seek(&Bound::Excluded(start), &Bound::Unbounded).unwrap();
                        &expected[expected.partition_point(|row| row.key() <= start.as_slice())..]
                    }
                    None => expected.as_slice(),
                };
                let mut after = start.clone();
                let mut decodes = BTreeMap::new();
                let mut batches = 0_u64;
                for wanted in wanted.chunks(page_rows).chain(core::iter::once(&[][..])) {
                    let Some((rows, reads)) = cursor.next() else {
                        assert!(wanted.is_empty(), "cursor ended before its expected keys");
                        break;
                    };
                    let rows = rows.unwrap();
                    batches += u64::from(!rows.is_empty());
                    assert_eq!(rows, wanted, "native pages follow the finite expected key order");
                    for row in &rows {
                        assert!(
                            after.as_ref().is_none_or(|after| row.key() > after.as_slice()),
                            "saved-position resume repeated its excluded start"
                        );
                        after = Some(row.key().to_vec());
                    }
                    assert!(
                        rows.iter().map(|row| row.key().len() + row.payload().len()).sum::<usize>()
                            <= byte_limit
                    );
                    for FileReads { file, bytes: _, payloads, metadata: _, cached: _ } in reads {
                        assert!(payloads <= 1, "one shared unit per source in a batch");
                        *decodes.entry(file.hash()).or_insert(0) += payloads;
                    }
                }
                assert!(cursor.next().is_none(), "cursor ended after its expected keys");
                assert_eq!(decodes.len(), last as usize);
                for decodes in decodes.values() {
                    assert!(
                        (1..=batches).contains(decodes),
                        "one shared unit may reopen for a new run in each batch"
                    );
                }
                assert!(reserved.load(Ordering::Relaxed) > 0);
                drop(cursor);
                assert_eq!(reserved.load(Ordering::Relaxed), 0);
            }
            drop(store);
            assert_eq!(budget.remaining(), budget.limit());
        }
    }

    /// A store whose entry under its prefix holds a snapshot at block 1 of every key and, above
    /// it, a changes file at each block through `last`, each writing the keys its block names;
    /// with the rows a read at `last` answers: the latest version of each key.
    fn fan_in(
        last: u32,
    ) -> (shukuzo_test_utils::directory::Scratch, Arc<crate::Store>, Entry, Vec<u8>, Vec<file::Row>)
    {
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
                    let value = Some(StorageBytes::inline(value.as_slice()));
                    let row = file::raw::storage(&key, block, value, 1024).unwrap();
                    let _ = latest.insert(key, row.clone());
                    row
                })
                .collect::<Vec<_>>();
            let mut output = tempfile::NamedTempFile::new_in(&store.core().directory).unwrap();
            let claim = crate::tests::write_file(
                output.as_file_mut(),
                (&store, &kind, &range),
                &rows,
                8 << 20,
            )
            .unwrap();
            let _ = output.persist(store.core().directory.join(claim.file.name())).unwrap();
            let record = file::Record {
                file: claim.file,
                range,
                crc: claim.footer_crc,
                writes: file::LogicalWrites::default(),
            };
            published.insert(store.core(), &(kind, block), &record).unwrap();
        }
        store.core().install(store.core().opened(published).unwrap());
        (directory, store, entry, prefix, latest.into_values().collect())
    }

    /// The byte limit of a [`fan_in`] batch, which holds its rows and its sources' slots.
    const FAN_IN_BATCH: usize = 512 << 10;

    /// One decoding suffices for a full fan-in read in one batch or two.
    #[test]
    fn a_resumed_read_at_the_most_files_keeps_its_one_decoding() {
        let read_fan_in = |rows: usize| {
            let last = u32::try_from(crate::close::SNAPSHOT_FILES).unwrap();
            let (_directory, store, entry, prefix, expected) = fan_in(last);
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
            let budget = Arc::new(
                shukuzo_core::memory::Budget::try_new(held + decoding + FAN_IN_BATCH).unwrap(),
            );
            let mut cursor = Rows::<file::Row>::new(
                Arc::clone(store.core()),
                &chain,
                Request {
                    entry,
                    block: last,
                    prefix,
                    limit: Limit { rows, bytes: FAN_IN_BATCH },
                    provenance: Provenance::Reported,
                    admit: budget.charge(0).unwrap(),
                },
                crate::store::Hold::Work(store.core().lease(last)),
                Arc::new(crate::state::kept::Publication::current(store.core())),
            );
            let mut batches = Vec::new();
            for (batch, _) in cursor.by_ref() {
                let batch = batch.unwrap();
                if batch.is_empty() {
                    break;
                }
                batches.push(batch);
            }
            drop(cursor);
            assert_eq!(budget.remaining(), budget.limit(), "the read returns what it admitted");
            (batches, expected)
        };

        let (batches, expected) = read_fan_in(1_024);
        assert_eq!(batches, [expected]);
        let (batches, expected) = read_fan_in(128);
        assert_eq!(batches.len(), 2);
        assert_eq!(batches.concat(), expected);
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
            let mut output = tempfile::NamedTempFile::new_in(&store.core().directory).unwrap();
            let claim = crate::tests::write_file(
                output.as_file_mut(),
                (&store, &kind, &range),
                &rows,
                8 << 20,
            )
            .unwrap();
            let _ = output.persist(store.core().directory.join(claim.file.name())).unwrap();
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
                    prefix: prefix.clone(),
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
                prefix: prefix.clone(),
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
        let mut output = tempfile::NamedTempFile::new_in(&store.core().directory).unwrap();
        let claim =
            crate::tests::write_file(output.as_file_mut(), (&store, &kind, &range), &rows, 8 << 20)
                .unwrap();
        let _ = output.persist(store.core().directory.join(claim.file.name())).unwrap();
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
                prefix: prefix.clone(),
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
        let mut output = tempfile::NamedTempFile::new_in(&store.core().directory).unwrap();
        let claim = crate::tests::write_file(
            output.as_file_mut(),
            (&store, &kind, &range),
            &rows,
            64 << 20,
        )
        .unwrap();
        let _ = output.persist(store.core().directory.join(claim.file.name())).unwrap();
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
                prefix,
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
                let mut output = tempfile::NamedTempFile::new_in(&store.core().directory).unwrap();
                let claim = crate::tests::write_file(
                    output.as_file_mut(),
                    (&store, &kind, &range),
                    rows,
                    8 << 20,
                )
                .unwrap();
                let _ = output.persist(store.core().directory.join(claim.file.name())).unwrap();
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
                prefix,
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

    /// A flat row reports the block its row names, and an admission refused before its copy
    /// refuses the point.
    #[test]
    fn flat_rows_report_their_block_after_admission() {
        let directory = shukuzo_test_utils::directory::scratch();
        let store = crate::store::tests::open(
            directory.path(),
            &[shukuzo_test_support::spec::small_genesis()],
        );
        let prefix = [7; 32];
        let keys = [0, 1].map(|suffix| [&prefix[..], &[suffix]].concat());
        let entry = Entry::Main(Entry::of(&keys[0]).into_owned());
        let merkle = crate::store::tests::stated(&store, |write| {
            for key in &keys {
                crate::state::flat::tests::insert(
                    write,
                    crate::state::flat::MAIN,
                    key.as_slice(),
                    Some(StorageBytes::inline(b"value".as_slice())),
                    1,
                );
            }
            crate::store::tests::applied(write, 1);
            crate::state::tests::merkle(
                &crate::state::flat::Trie::open(write, &crate::state::flat::MAIN).unwrap(),
            )
            .unwrap()
            .0
        });
        let write = store.core().db.begin_write().unwrap();
        let _ = write.open_table(crate::store::RESUME).unwrap().insert(0, (1, [0; 32])).unwrap();
        store.commit_flushed(write, store.core().facts()).unwrap();
        crate::store::tests::overlay(&store, merkle);
        let mut published = store.core().facts();
        published.held = crate::state::held::tests::over(1);
        store.core().install(store.core().opened(published).unwrap());
        let mut admit = shukuzo_core::memory::Charge::default();
        let (rows, _) = read(
            &store,
            Request {
                entry: entry.clone(),
                block: 1,
                prefix: prefix.to_vec(),
                limit: Limit { rows: 1, bytes: 1024 },
                provenance: Provenance::Reported,
                admit: admit.split(0),
            },
        )
        .unwrap();
        assert_eq!(
            rows.unwrap().iter().map(|row| (row.key().to_vec(), row.block)).collect::<Vec<_>>(),
            [(keys[0].clone(), 1)]
        );
        let (row, _) = exact(
            store.core(),
            &store.chain().genesis_hash(),
            &entry,
            &keys[1],
            1,
            &crate::store::Hold::Work(store.core().lease(1)),
            Provenance::Reported,
            &mut admit,
        );
        assert_eq!(row.unwrap().unwrap().block, 1);
        let mut refuse = crate::tests::observed_charge(|_| false);
        let (row, _) = exact(
            store.core(),
            &store.chain().genesis_hash(),
            &entry,
            &keys[1],
            1,
            &crate::store::Hold::Work(store.core().lease(1)),
            Provenance::Reported,
            &mut refuse,
        );
        assert!(matches!(row, Err(error) if error.kind() == crate::ErrorKind::Exhausted));
        let (rows, _) = read(
            &store,
            Request {
                entry: entry.clone(),
                block: 1,
                prefix: prefix.to_vec(),
                limit: Limit { rows: 1, bytes: 1024 },
                provenance: Provenance::Reported,
                admit: refuse.split(0),
            },
        )
        .unwrap();
        assert!(matches!(rows, Err(error) if error.kind() == crate::ErrorKind::Exhausted));
    }

    /// A flat row reports the block of the latest snapshot through the drained block, as a read
    /// at that snapshot's own block does, though the snapshot follows the applied range whose
    /// state the rows hold.
    #[test]
    fn flat_rows_report_the_write_before_a_later_snapshot() {
        let directory = shukuzo_test_utils::directory::scratch();
        let store = crate::store::tests::open(
            directory.path(),
            &[shukuzo_test_support::spec::small_genesis()],
        );
        let prefix = [7; 32];
        let keys = [0, 1].map(|suffix| [&prefix[..], &[suffix]].concat());
        let entry = Entry::Main(Entry::of(&keys[0]).into_owned());
        let merkle = crate::store::tests::stated(&store, |write| {
            for key in &keys {
                crate::state::flat::tests::insert(
                    write,
                    crate::state::flat::MAIN,
                    key.as_slice(),
                    Some(StorageBytes::inline(b"value".as_slice())),
                    1,
                );
            }
            crate::store::tests::applied(write, 1);
            crate::state::tests::merkle(
                &crate::state::flat::Trie::open(write, &crate::state::flat::MAIN).unwrap(),
            )
            .unwrap()
            .0
        });
        let (snapshot, drained) = (3, 4);
        let write = store.core().db.begin_write().unwrap();
        let _ =
            write.open_table(crate::store::RESUME).unwrap().insert(0, (drained, [0; 32])).unwrap();
        store.commit_flushed(write, store.core().facts()).unwrap();
        crate::store::tests::overlay(&store, merkle);
        let mut published = store.core().facts();
        let kind = Kind::Storage(Storage::Snapshot(entry.clone()));
        let range = file::Range::Snapshot(snapshot);
        let rows: Vec<_> = keys
            .iter()
            .map(|key| {
                file::raw::storage(
                    key,
                    snapshot,
                    Some(StorageBytes::inline(b"value".as_slice())),
                    1024,
                )
                .unwrap()
            })
            .collect();
        let mut output = tempfile::NamedTempFile::new_in(&store.core().directory).unwrap();
        let claim =
            crate::tests::write_file(output.as_file_mut(), (&store, &kind, &range), &rows, 8 << 20)
                .unwrap();
        let _ = output.persist(store.core().directory.join(claim.file.name())).unwrap();
        published
            .insert(
                store.core(),
                &(kind, snapshot),
                &file::Record {
                    file: claim.file,
                    range,
                    crc: claim.footer_crc,
                    writes: file::LogicalWrites::default(),
                },
            )
            .unwrap();
        published.held = crate::state::held::tests::over(drained);
        commit_files(&store, store.core().db.begin_write().unwrap(), published);
        assert_eq!(store.core().published.load().published.view.applied, 1);
        let mut admit = shukuzo_core::memory::Charge::default();
        let (row, _) = exact(
            store.core(),
            &store.chain().genesis_hash(),
            &entry,
            &keys[1],
            drained,
            &crate::store::Hold::Work(store.core().lease(drained)),
            Provenance::Reported,
            &mut admit,
        );
        assert_eq!(row.unwrap().unwrap().block, 1);
        let (rows, _) = read(
            &store,
            Request {
                entry: entry.clone(),
                block: drained,
                prefix: prefix.to_vec(),
                limit: Limit { rows: 1, bytes: 1024 },
                provenance: Provenance::Reported,
                admit: admit.split(0),
            },
        )
        .unwrap();
        assert_eq!(
            rows.unwrap().iter().map(|row| (row.key().to_vec(), row.block)).collect::<Vec<_>>(),
            [(keys[0].clone(), 1)]
        );
    }

    #[test]
    fn flat_available_rows_keep_their_write_blocks() {
        let code = crate::import::tests::kept::runtime(false);
        let (_directory, store, _) =
            crate::import::tests::kept::history([code.clone(), code.clone(), code.clone(), code]);
        let head = store.core().published.load().published.committed.unwrap().number();
        assert!(crate::state::kept::holding::flat_available(
            &store.core().published.load().published,
            head
        ));
        let prefix = storage::encode_storage_key_prefix("Kept", "Second");
        let key = [prefix.as_slice(), &[9; 32]].concat();
        let entry = Entry::Main(Entry::of(&key).into_owned());
        let mut admit = shukuzo_core::memory::Charge::default();
        let genesis = store.chain().genesis_hash();
        let mut point = |block| {
            exact(
                store.core(),
                &genesis,
                &entry,
                &key,
                block,
                &crate::store::Hold::Work(store.core().lease(block)),
                Provenance::Reported,
                &mut admit,
            )
            .0
            .unwrap()
            .unwrap()
        };
        // reason: the key is written once, by the store's first snapshot point, so every later
        // block reads that write.
        let written = point(head - 1);
        assert!(written.block <= 4092, "{}", written.block);
        let at_head = point(head);
        assert_eq!(at_head.block, written.block);
        assert_eq!(at_head.payload(), written.payload());
        let (rows, _) = read(
            &store,
            Request {
                entry: entry.clone(),
                block: head,
                prefix: prefix.to_vec(),
                limit: Limit { rows: 1024, bytes: 1 << 20 },
                provenance: Provenance::Reported,
                admit: admit.split(0),
            },
        )
        .unwrap();
        let rows = rows.unwrap();
        let row = rows.iter().find(|row| row.key() == key).unwrap();
        assert_eq!(row.block, written.block);
    }
    /// A scan selecting `block` reports each row's write block as the exact point read of its key
    /// does, at the head, at an open block and, after the close, at a closed one.
    #[test]
    fn scans_report_the_point_reads_write_blocks() {
        let code = crate::import::tests::kept::runtime(false);
        let (_directory, store, _) =
            crate::import::tests::kept::history([code.clone(), code.clone(), code.clone(), code]);
        let genesis = store.chain().genesis_hash();
        let mut admit = shukuzo_core::memory::Charge::default();
        let mut agree = |block: u32| {
            for name in ["Written", "Second"] {
                let prefix = storage::encode_storage_key_prefix("Kept", name);
                let entry = Entry::Main(Entry::of(&prefix).into_owned());
                let (rows, _) = read(
                    &store,
                    Request {
                        entry: entry.clone(),
                        block,
                        prefix: prefix.to_vec(),
                        limit: Limit { rows: 1024, bytes: 1 << 20 },
                        provenance: Provenance::Reported,
                        admit: admit.split(0),
                    },
                )
                .unwrap();
                let rows = rows.unwrap();
                assert!(!rows.is_empty(), "{name} at {block}");
                for row in rows {
                    let point = exact(
                        store.core(),
                        &genesis,
                        &entry,
                        row.key(),
                        block,
                        &crate::store::Hold::Work(store.core().lease(block)),
                        Provenance::Reported,
                        &mut admit,
                    )
                    .0
                    .unwrap()
                    .unwrap();
                    assert_eq!(
                        (row.block, row.payload()),
                        (point.block, point.payload()),
                        "{name} at {block}"
                    );
                }
            }
        };
        let head = store.core().published.load().published.committed.unwrap().number();
        agree(head);
        agree(head - 1);
        let _ = store.close().unwrap();
        assert!(store.core().published.load().published.drained() > head - 1);
        agree(head - 1);
        // reason: a store cut during native synchronization reopens with an entry whose snapshot
        // is below the applied block and whose later changes the flat rows alone hold.
        let written = Entry::Main(
            Entry::of(&storage::encode_storage_key_prefix("Kept", "Written")).into_owned(),
        );
        let mut published = store.core().facts();
        let cut: Vec<_> = published
            .catalogue
            .iter()
            .filter(|((kind, from), _)| {
                matches!(kind, Kind::Storage(Storage::Changes(entry)) if entry == &written)
                    || matches!(kind, Kind::Storage(Storage::Snapshot(entry)) if entry == &written && *from > 4092)
            })
            .map(|(key, _)| key.clone())
            .collect();
        assert_ne!(cut, Vec::new());
        for key in &cut {
            published.remove(key);
        }
        assert_eq!(
            crate::state::kept::holding::source(&published, &published.catalogue, &written, head)
                .boundary(),
            Some(4092)
        );
        assert!(published.view.applied > 4092);
        store.core().install(store.core().opened(published).unwrap());
        agree(head);
    }

    fn assert_flat_scan_matches_exact(
        history: &crate::store::drain::tests::History,
        prefix: &[u8; 32],
    ) {
        let published = history.store.core().published.load_full();
        let head = published.published.committed.unwrap().number();
        assert!(crate::state::kept::holding::flat_available(&published.published, head));
        let state = history.store.state().unwrap();
        let bounds = (Bound::Included(prefix.as_slice()), Bound::Unbounded);
        let scanned: Vec<_> = state
            .flat()
            .owned_rows(None, &bounds)
            .unwrap()
            .map(Result::unwrap)
            .filter(|(row, _)| row.starts_with(prefix))
            .map(|(row, value)| (row, value.bytes))
            .collect();
        let entry = Entry::Main(Entry::of(prefix).into_owned());
        let mut admit = shukuzo_core::memory::Charge::default();
        let genesis = history.store.chain().genesis_hash();
        let mut expected = Vec::new();
        for id in 0..8_u8 {
            let candidate = [prefix.as_slice(), &[id; 8]].concat();
            let point = exact(
                history.store.core(),
                &genesis,
                &entry,
                &candidate,
                head,
                &crate::store::Hold::Work(history.store.core().lease(head)),
                Provenance::Applied,
                &mut admit,
            )
            .0
            .unwrap()
            .and_then(|row| row.into_stored().unwrap())
            .map(|stored| (candidate, stored.bytes));
            if let Some(pair) = point {
                expected.push(pair);
            }
        }
        assert_eq!(scanned, expected);
    }

    #[test]
    fn flat_rows_match_full_history_across_close_and_reopen() {
        let blocks_per_file = 64_u32;
        let prefix = [0x42_u8; 32];
        let key = |id: u8| [prefix.as_slice(), &[id; 8]].concat();
        let mut history = crate::store::drain::tests::History::new(
            blocks_per_file,
            vec![(
                None,
                vec![
                    (key(0), Some(Vec::from(b"seed-0"))),
                    (key(1), Some(Vec::from(b"seed-1"))),
                    (key(2), Some(Vec::from(b"r0-k2"))),
                    (key(3), Some(Vec::from(b"r0-k3"))),
                ],
            )],
        );
        // Range 1 (`64..=127`): drain segments, verify mixed flat + indexed + held, then close.
        for number in blocks_per_file..2 * blocks_per_file {
            let writes = match number {
                65 => vec![(key(1), None), (key(4), Some(Vec::from(b"r1-k4")))],
                80 => {
                    vec![(key(2), Some(Vec::from(b"r1-k2"))), (key(5), Some(Vec::from(b"r1-k5")))]
                }
                95 => vec![(key(3), None), (key(6), Some(Vec::from(b"r1-k6")))],
                127 => vec![(key(0), Some(Vec::from(b"r1-end"))), (key(4), None)],
                _ => vec![(key(7), Some(Vec::from(number.to_le_bytes())))],
            };
            let _ = history.commit(writes, Vec::new());
            if (number + 1).is_multiple_of(limits::SEGMENT_BLOCKS) {
                crate::store::tests::drain(&history.store);
            }
            if number == 96 {
                assert!(!history.store.core().published.load_full().published.indexes.is_empty());
                assert_flat_scan_matches_exact(&history, &prefix);
            }
        }
        history.store.close_all().unwrap();
        assert!(history.store.core().published.load_full().published.indexes.is_empty());
        assert_flat_scan_matches_exact(&history, &prefix);
        // Range 2: drain one full segment past `applied` (127), then verify before and after reopen.
        for number in 2 * blocks_per_file..2 * blocks_per_file + limits::SEGMENT_BLOCKS + 6 {
            let writes = match number {
                135 => {
                    vec![(key(5), Some(Vec::from(b"r2-k5"))), (key(6), Some(Vec::from(b"r2-k6")))]
                }
                _ => vec![(key(7), Some(Vec::from(number.to_le_bytes())))],
            };
            let _ = history.commit(writes, Vec::new());
            if (number + 1).is_multiple_of(limits::SEGMENT_BLOCKS) {
                crate::store::tests::drain(&history.store);
            }
        }
        assert!(!history.store.core().published.load_full().published.indexes.is_empty());
        assert_flat_scan_matches_exact(&history, &prefix);
        let reopened = history.reopened();
        assert!(!reopened.store.core().published.load_full().published.indexes.is_empty());
        assert_flat_scan_matches_exact(&reopened, &prefix);
    }

    #[track_caller]
    fn assert_point_reads_agree(
        store: &Arc<crate::Store>,
        head: &crate::finality::Finalized,
        entry: &Entry,
        block: u32,
        key: &[u8],
        expected: Option<(u32, u32, Option<&[u8]>)>,
    ) {
        let captured = store
            .history(
                head,
                &[crate::import::Requested {
                    entries: BTreeSet::from([entry.clone()]),
                    blocks: block..=block,
                }],
                None,
            )
            .unwrap();
        let sources = store.require_point(head, entry, block).unwrap();
        for provenance in [Provenance::Applied, Provenance::Reported] {
            let (point_row, point_reads) = captured.point_row(
                entry,
                block,
                key,
                provenance,
                &mut shukuzo_core::memory::Charge::default(),
            );
            let point_row = point_row.unwrap();
            let (source_row, source_reads) =
                sources.row(key, provenance, &mut shukuzo_core::memory::Charge::default());
            let source_row = source_row.unwrap();
            let mut cursor_rows = Vec::new();
            for (batch, _) in captured
                .point_rows(
                    entry.clone(),
                    block,
                    key.to_vec(),
                    16,
                    1 << 20,
                    provenance,
                    shukuzo_core::memory::Charge::default(),
                )
                .unwrap()
            {
                cursor_rows.extend(batch.unwrap());
            }
            assert_eq!(point_reads, [], "{provenance:?}");
            assert_eq!(source_reads, [], "{provenance:?}");
            assert_eq!(point_row, source_row, "{provenance:?}");
            let exact_rows: Vec<_> = point_row.into_iter().collect();
            assert_eq!(exact_rows, cursor_rows, "{provenance:?}");
            match expected {
                Some((applied_block, reported_block, value)) => {
                    let row = exact_rows.first().unwrap();
                    let expected_block = match provenance {
                        Provenance::Applied => applied_block,
                        Provenance::Reported => reported_block,
                    };
                    assert_eq!(row.block, expected_block, "{provenance:?}");
                    assert_eq!(
                        file::storage(row.payload()).unwrap().map(|stored| stored.bytes),
                        value,
                        "{provenance:?}"
                    );
                }
                None => assert!(exact_rows.is_empty(), "{provenance:?}: {exact_rows:?}"),
            }
        }
    }

    /// A closed deletion with no later snapshot answers identically through exact and cursor flat
    /// reads, before and after the range closes, for both main and child entries.
    #[test]
    fn closed_deletion_reads_identically_through_exact_and_cursor_flat_reads() {
        let blocks_per_file = 64_u32;
        let prefix = [0x43_u8; 32];
        let keys = [0_u8, 1, 2].map(|id| [prefix.as_slice(), &[id; 8]].concat());
        let child = sp_storage::ChildInfo::new_default(b"child");
        let mut history = crate::store::drain::tests::History::new(
            blocks_per_file,
            vec![
                (
                    None,
                    vec![
                        (keys[0].clone(), Some(Vec::from(b"seed-0"))),
                        (keys[1].clone(), Some(Vec::from(b"seed-1"))),
                        (keys[2].clone(), Some(Vec::from(b"seed-2"))),
                    ],
                ),
                (
                    Some(child.clone()),
                    vec![
                        (Vec::from(b"c0"), Some(Vec::from(b"child-0"))),
                        (Vec::from(b"c1"), Some(Vec::from(b"child-1"))),
                        (Vec::from(b"c2"), Some(Vec::from(b"child-2"))),
                    ],
                ),
            ],
        );
        for number in blocks_per_file..2 * blocks_per_file {
            if number == 65 {
                let _ = history.commit(
                    vec![(keys[1].clone(), None)],
                    vec![(child.clone(), vec![(Vec::from(b"c1"), None)])],
                );
            } else {
                let _ = history.commit(Vec::new(), Vec::new());
            }
        }
        let main_entry = Entry::Main(Entry::of(&prefix).into_owned());
        let child_entry = Entry::Child(child.storage_key().to_vec().into());
        let head = history.store.authority_set().head().unwrap().clone();
        assert_point_reads_agree(
            &history.store,
            &head,
            &main_entry,
            127,
            &keys[1],
            Some((65, 65, None)),
        );
        assert_point_reads_agree(
            &history.store,
            &head,
            &main_entry,
            127,
            &keys[0],
            Some((63, 63, Some(b"seed-0"))),
        );
        assert_point_reads_agree(
            &history.store,
            &head,
            &child_entry,
            127,
            b"c1",
            Some((65, 65, None)),
        );
        assert_point_reads_agree(
            &history.store,
            &head,
            &child_entry,
            127,
            b"c0",
            Some((63, 63, Some(b"child-0"))),
        );

        history.store.close_all().unwrap();
        let published = history.store.core().published.load_full();
        assert_eq!(published.published.view.applied, 127);
        assert!(published.published.indexes.is_empty());
        for entry in [&main_entry, &child_entry] {
            assert!(
                !published.published.catalogue.keys().any(|(kind, at)| {
                    matches!(kind, Kind::Storage(Storage::Snapshot(found)) if found == entry)
                        && *at >= 65
                }),
                "no snapshot at or after the deletion for {entry:?}"
            );
        }
        drop(published);

        assert_point_reads_agree(&history.store, &head, &main_entry, 127, &keys[1], None);
        assert_point_reads_agree(
            &history.store,
            &head,
            &main_entry,
            127,
            &keys[0],
            Some((127, 63, Some(b"seed-0"))),
        );
        assert_point_reads_agree(&history.store, &head, &child_entry, 127, b"c1", None);
        assert_point_reads_agree(
            &history.store,
            &head,
            &child_entry,
            127,
            b"c0",
            Some((127, 63, Some(b"child-0"))),
        );
    }

    const D1_BLOCKS_PER_FILE: u32 = 64;
    const D1_BEFORE_FIRST: u32 = 65;
    const D1_FIRST_WRITE: u32 = 70;
    const D1_BEFORE_SECOND: u32 = 130;
    const D1_SECOND_WRITE: u32 = 135;
    const D1_HEAD_BLOCK: u32 = 191;
    const D1_BATCH_BYTES: usize = 1024;

    fn d1_d3_fixture()
    -> (crate::store::drain::tests::History, Entry, [Vec<u8>; 3], crate::finality::Finalized) {
        let prefix = storage::encode_storage_key_prefix("Pallet", "Map");
        let keys = [0_u8, 1, 2].map(|id| [prefix.as_slice(), &[id; 8]].concat());
        let [key0, key1, key2] = &keys;
        let mut history = crate::store::drain::tests::History::new(
            D1_BLOCKS_PER_FILE,
            vec![(
                None,
                vec![
                    (key0.clone(), Some(Vec::from(b"v0-seed"))),
                    (key1.clone(), Some(Vec::from(b"v1-seed"))),
                ],
            )],
        );
        for number in D1_BLOCKS_PER_FILE..=D1_HEAD_BLOCK {
            let writes = match number {
                D1_FIRST_WRITE => vec![(key0.clone(), Some(Vec::from(b"v0-70")))],
                D1_SECOND_WRITE => vec![
                    (key0.clone(), Some(Vec::from(b"v0-135"))),
                    (key1.clone(), None),
                    (key2.clone(), Some(Vec::from(b"v2-135"))),
                ],
                _ => Vec::new(),
            };
            let _ = history.commit(writes, Vec::new());
            if (number + 1).is_multiple_of(D1_BLOCKS_PER_FILE) {
                history.store.close_all().unwrap();
            }
        }
        let entry = Entry::Main(Entry::of(&prefix).into_owned());
        let head = history.store.authority_set().head().unwrap().clone();
        (history, entry, keys, head)
    }

    #[test]
    fn key_write_ranges_and_finalized_number_match_history() {
        let (history, entry, [key0, _, key2], head) = d1_d3_fixture();
        let view = history.store.read_view();
        let mut admit = shukuzo_core::memory::Charge::default();

        assert_eq!(view.finalized_number(&history.store.chain().genesis_hash()).unwrap(), Some(0));
        assert_eq!(view.finalized_number(&head.hash()).unwrap(), Some(D1_HEAD_BLOCK));
        assert_eq!(view.finalized_number(&H256::repeat_byte(0xAA)).unwrap(), None);

        let ranges0 =
            view.key_write_ranges(&head, &entry, &key0, &(0..=D1_HEAD_BLOCK), &mut admit).unwrap();
        assert!(ranges0.iter().any(|range| range.contains(&D1_FIRST_WRITE)), "{ranges0:?}");
        assert!(ranges0.iter().any(|range| range.contains(&D1_SECOND_WRITE)), "{ranges0:?}");
        let ranges2 =
            view.key_write_ranges(&head, &entry, &key2, &(0..=D1_HEAD_BLOCK), &mut admit).unwrap();
        assert!(!ranges2.iter().any(|range| range.contains(&D1_FIRST_WRITE)), "{ranges2:?}");
        assert!(ranges2.iter().any(|range| range.contains(&D1_SECOND_WRITE)), "{ranges2:?}");
    }

    #[test]
    fn point_pairs_and_historical_as_of_rows_agree() {
        let (history, entry, [key0, key1, key2], head) = d1_d3_fixture();
        let view = history.store.read_view();
        let mut admit = shukuzo_core::memory::Charge::default();
        let pairs: &[(Option<&[u8]>, u32)] = &[
            (Some(&key0), D1_BEFORE_FIRST),
            (Some(&key0), D1_FIRST_WRITE),
            (Some(&key0), D1_SECOND_WRITE),
            (Some(&key1), D1_BEFORE_SECOND),
            (Some(&key1), D1_SECOND_WRITE),
            (Some(&key2), D1_BEFORE_SECOND),
            (Some(&key2), D1_SECOND_WRITE),
        ];
        let (rows, _) =
            view.point_pairs(&head, &entry, pairs, Provenance::Reported, &mut admit).unwrap();
        let summary: Vec<Option<(u32, Vec<u8>)>> = rows
            .into_iter()
            .map(|row| {
                row.map(|row| {
                    let bytes = file::storage(row.payload()).unwrap().unwrap().bytes.to_vec();
                    (row.block, bytes)
                })
            })
            .collect();
        assert_eq!(
            summary,
            vec![
                Some((63, b"v0-seed".to_vec())),
                Some((D1_FIRST_WRITE, b"v0-70".to_vec())),
                Some((D1_SECOND_WRITE, b"v0-135".to_vec())),
                Some((63, b"v1-seed".to_vec())),
                None,
                None,
                Some((D1_SECOND_WRITE, b"v2-135".to_vec())),
            ]
        );
        let stream = view
            .as_of_rows(
                &head,
                entry.clone(),
                D1_BEFORE_SECOND,
                Entry::of(&key0).bytes().to_vec(),
                None,
                2,
                D1_BATCH_BYTES,
                Provenance::Reported,
                shukuzo_core::memory::Charge::default(),
            )
            .unwrap();
        let mut found = Vec::new();
        for (batch, _) in stream {
            for row in batch.unwrap() {
                let bytes = file::storage(row.payload()).unwrap().unwrap().bytes.to_vec();
                found.push((row.key().to_vec(), row.block, bytes));
            }
        }
        assert_eq!(
            found,
            vec![
                (key0.clone(), D1_FIRST_WRITE, b"v0-70".to_vec()),
                (key1.clone(), 63, b"v1-seed".to_vec())
            ]
        );
        let resumed = view
            .as_of_rows(
                &head,
                entry,
                D1_BEFORE_SECOND,
                Entry::of(&key0).bytes().to_vec(),
                Some(&key0),
                2,
                D1_BATCH_BYTES,
                Provenance::Reported,
                shukuzo_core::memory::Charge::default(),
            )
            .unwrap();
        let mut tail = Vec::new();
        for (batch, _) in resumed {
            for row in batch.unwrap() {
                let bytes = file::storage(row.payload()).unwrap().unwrap().bytes.to_vec();
                tail.push((row.key().to_vec(), row.block, bytes));
            }
        }
        assert_eq!(tail, vec![(key1, 63, b"v1-seed".to_vec())]);
    }
}
