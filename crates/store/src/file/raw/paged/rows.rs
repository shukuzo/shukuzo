//! Key- and block-order rows over a paged region.
//!
//! Key order walks runs. Block order delivers in passes: each reads once the pages whose block
//! spans can hold the next rows and keeps the next rows, each run's key once and the payloads
//! beside it in one arena, within `BATCH_ROWS` and `BATCH_BYTES` or the reader's budget, then
//! counts them into block order.

use core::cmp::Ordering;
use core::ops::{Bound, ControlFlow, RangeInclusive};
use core::{fmt, mem};

use crate::StoreError;
use crate::file::raw::paged::{At, Decoding, Descriptor, Loaded, Pages, Version};
use crate::file::raw::{Reads, Row, StorageRow, Workspace, length, size};
use crate::generation::Direction;

#[derive(Clone, Copy)]
struct Next {
    index: usize,
    block: u32,
    len: u64,
}

#[derive(Default)]
struct Keyed {
    started: bool,
    done: bool,
    at: Option<At>,
    index: usize,
    run: Option<Loaded>,
    next: Option<Next>,
}

/// Rows one block-order pass of a query keeps at most.
pub(crate) const BATCH_ROWS: usize = 1 << 14;
/// Key and payload bytes one block-order pass of a query keeps at most; a larger row is kept
/// alone.
pub(crate) const BATCH_BYTES: usize = 2 << 20;

/// One row a block-order pass keeps: its block, the arena offsets of its run's key and of its
/// native payload, and the payload's length.
#[derive(Clone, Copy)]
struct Kept {
    block: u32,
    key: u32,
    payload: u32,
    len: u32,
}

const _: () = assert!(size_of::<Kept>() == 4 * size_of::<u32>(), "a kept row is four words");

/// What a kept row holds beside its key and payload: its entry and its place in delivery order.
const ENTRY: usize = size_of::<Kept>() + size_of::<u32>();
/// The length word before each run's key in the arena.
const KEY_LEN: usize = size_of::<u32>();

/// An arena offset; a pass's arena stays within 32-bit offsets.
fn offset(at: usize) -> u32 {
    u32::try_from(at).expect("a pass's arena and rows stay within 32-bit offsets")
}

/// The key of the run whose length word starts at `at` in `arena`.
fn key_at(arena: &[u8], at: u32) -> &[u8] {
    let at = crate::file::raw::paged::widen(at);
    let len = crate::file::raw::paged::widen(u32::from_le_bytes(crate::file::raw::paged::chunk(
        arena, at,
    )));
    arena.get(at + KEY_LEN..).and_then(|key| key.get(..len)).expect("a kept run holds its key")
}

/// Block-order progress: the last delivered or sought (block, key), and the current pass's rows
/// with how many were delivered. It owns no file or pruning identity.
#[derive(Default)]
pub(crate) struct BlockScan {
    started: bool,
    after: Option<(u32, Vec<u8>)>,
    /// The pass's rows in the order the walk met them.
    kept: Vec<Kept>,
    /// Each kept run's key after its length word, then the run's kept payloads.
    arena: Vec<u8>,
    /// The kept rows in delivery order.
    order: Vec<u32>,
    /// Per block of the pass, its kept rows, then where they start in `order`.
    counts: Vec<u32>,
    minor: usize,
    /// Whether the current pass kept every row after `after`.
    last: bool,
}

impl BlockScan {
    fn get(&self, index: u32) -> Kept {
        *self
            .kept
            .get(crate::file::raw::paged::widen(index))
            .expect("a pass orders only the rows it keeps")
    }

    fn key(&self, kept: Kept) -> &[u8] {
        key_at(&self.arena, kept.key)
    }

    fn payload(&self, kept: Kept) -> &[u8] {
        let at = crate::file::raw::paged::widen(kept.payload);
        self.arena
            .get(at..at + crate::file::raw::paged::widen(kept.len))
            .expect("a kept row holds its payload")
    }

    /// Orders the kept rows into `order`: by their block's rank in `window`, then in the order
    /// the walk met them, reversed in reverse.
    fn sort(&mut self, window: Window) {
        self.counts.clear();
        self.counts.resize(window.ranks(), 0);
        for kept in &self.kept {
            *self
                .counts
                .get_mut(crate::file::raw::paged::widen(window.rank(kept.block)))
                .expect("a kept row is in its pass") += 1;
        }
        let mut total = 0;
        for count in &mut self.counts {
            total += mem::replace(count, total);
        }
        self.order.clear();
        self.order.resize(self.kept.len(), 0);
        for (index, kept) in self.kept.iter().enumerate() {
            let start = self
                .counts
                .get_mut(crate::file::raw::paged::widen(window.rank(kept.block)))
                .expect("a kept row is in its pass");
            *self
                .order
                .get_mut(crate::file::raw::paged::widen(*start))
                .expect("a block's rows fit its place") = offset(index);
            *start += 1;
        }
        // Each count now ends its block's rows.
        if window.reverse {
            let mut from = 0;
            for &end in &self.counts {
                self.order
                    .get_mut(from..crate::file::raw::paged::widen(end))
                    .expect("a block's rows fit its place")
                    .reverse();
                from = crate::file::raw::paged::widen(end);
            }
        }
    }
}

/// The blocks a block-order pass can deliver, and the direction it delivers them in.
#[derive(Clone, Copy)]
struct Window {
    reverse: bool,
    start: u32,
    end: u32,
}

impl Window {
    /// The place of `block` among the window's blocks in delivery order.
    const fn rank(self, block: u32) -> u32 {
        if self.reverse { self.end - block } else { block - self.start }
    }

    /// How many blocks the window holds.
    fn ranks(self) -> usize {
        match self.end.checked_sub(self.start) {
            Some(span) => crate::file::raw::paged::widen(span) + 1,
            None => 0,
        }
    }

    /// The place in delivery order of the row met `index`th of `met` at `rank`: by rank, then in
    /// the order the walk met the rows, reversed in reverse.
    const fn place(self, rank: u32, index: usize, met: usize) -> (u32, usize) {
        (rank, if self.reverse { met - index } else { index })
    }
}

/// One block-order pass while it fills: the blocks it can deliver, the rows it keeps within its
/// room, and the rank of its cut. The walk meets runs in key order, so a row it meets later and
/// keeps lies before the cut's block, or in reverse no further than that block.
struct Pass<'active> {
    window: Window,
    capacity: usize,
    limit: usize,
    scan: BlockScan,
    /// The arena offset of the current run's key, once the pass keeps a row of it.
    head: Option<u32>,
    /// The highest rank the pass keeps.
    top: u32,
    cut: Option<u32>,
    counted: Option<Counting<'active>>,
}

/// A count of versions from run headers and block positions; no value is read.
struct Counting<'active> {
    count: usize,
    exact: Option<&'active [u8]>,
    active: Option<&'active dyn Fn() -> bool>,
}

impl Counting<'_> {
    /// Whether a run of `key` lies outside the counted selection's one key.
    fn excludes(&self, key: &[u8]) -> bool {
        self.exact.is_some_and(|exact| exact != key)
    }

    /// Counts one selected version, refusing once the count's caller is no longer active.
    fn version(&mut self) -> Result<(), StoreError> {
        crate::import::require_active(self.active)?;
        self.count = self.count.checked_add(1).ok_or(StoreError::CountOverflow)?;
        Ok(())
    }
}

impl Pass<'_> {
    /// Whether a row the walk meets now at `rank` lies past the cut.
    fn excludes(&self, rank: u32) -> bool {
        self.cut.is_some_and(|cut| rank > cut || (rank == cut && !self.window.reverse))
    }

    /// The blocks a row the walk meets now can be kept in, or none.
    fn bounds(&self) -> Option<(u32, u32)> {
        let Window { reverse, start, end } = self.window;
        match self.cut {
            Some(cut) if reverse => Some((end - cut, end)),
            Some(cut) => cut.checked_sub(1).map(|last| (start, start + last)),
            None => Some((start, end)),
        }
    }

    /// Cuts the pass where the rows before the cut, which it keeps, leave a quarter of its room
    /// and room for the row of `need` bytes at `rank` the walk meets now, should that row
    /// precede the cut. Each kept row counts its run's key, so the count bounds what they hold;
    /// a first row that precedes the row met now is kept whatever its size.
    fn shrink(&mut self, rank: u32, need: usize) {
        let window = self.window;
        self.scan.sort(window);
        let rows = self.capacity.saturating_sub((self.capacity / 4).max(1));
        let bytes = self.limit.saturating_sub(need.max(self.limit / 4));
        // The walk meets the row it holds now last.
        let met = self.scan.kept.len();
        let row = window.place(rank, met, met);
        let mut held = 0;
        let mut stop = row;
        for (count, &index) in self.scan.order.iter().enumerate() {
            let kept = self.scan.get(index);
            let at =
                window.place(window.rank(kept.block), crate::file::raw::paged::widen(index), met);
            let size =
                crate::file::raw::paged::widen(kept.len) + KEY_LEN + self.scan.key(kept).len();
            let first = count == 0 && at < row;
            if !first && (count >= rows || held + size > bytes) {
                stop = at;
                break;
            }
            held += size;
        }
        self.cut = Some(stop.0);
        self.compact(stop, met);
    }

    /// Keeps the rows before `stop` in delivery order of the `met` kept, moving their keys and
    /// payloads down the arena in the order the walk met them.
    fn compact(&mut self, stop: (u32, usize), met: usize) {
        let window = self.window;
        let head = self.head.take();
        let mut write = 0;
        let mut length = 0;
        let mut run = None;
        self.top = 0;
        for index in 0..met {
            let kept = self.scan.get(offset(index));
            let at = window.place(window.rank(kept.block), index, met);
            if at >= stop {
                continue;
            }
            let key = match run {
                Some((from, to)) if from == kept.key => to,
                Some(_) | None => {
                    let to = offset(write);
                    let len = KEY_LEN + self.scan.key(kept).len();
                    write = move_within(
                        &mut self.scan.arena,
                        crate::file::raw::paged::widen(kept.key),
                        len,
                        write,
                    );
                    if head == Some(kept.key) {
                        self.head = Some(to);
                    }
                    run = Some((kept.key, to));
                    to
                }
            };
            let payload = offset(write);
            write = move_within(
                &mut self.scan.arena,
                crate::file::raw::paged::widen(kept.payload),
                crate::file::raw::paged::widen(kept.len),
                write,
            );
            *self.scan.kept.get_mut(length).expect("a kept row moves no later") =
                Kept { block: kept.block, key, payload, len: kept.len };
            length += 1;
            self.top = self.top.max(at.0);
        }
        self.scan.kept.truncate(length);
        self.scan.arena.truncate(write);
    }
}

/// Moves the `len` bytes at `from` in `arena` to `to`, at most `from`, and returns where they end.
fn move_within(arena: &mut [u8], from: usize, len: usize, to: usize) -> usize {
    assert!(to <= from && from + len <= arena.len(), "a kept row moves down within the arena");
    #[expect(
        clippy::disallowed_methods,
        reason = "the assertion above keeps the source and the destination within the arena"
    )]
    arena.copy_within(from..from + len, to);
    to + len
}

/// Key-ordered rows, with each key's versions in block order.
pub struct KeyRows<'file> {
    pages: Pages<'file>,
    decoding: Decoding,
    blocks: RangeInclusive<u32>,
    prefix: Option<Vec<u8>>,
    from_key: Bound<Vec<u8>>,
    to_key: Bound<Vec<u8>>,
    latest: bool,
    exact: bool,
    keyed: Keyed,
}

impl fmt::Debug for KeyRows<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("KeyRows").field("blocks", &self.blocks).finish_non_exhaustive()
    }
}

/// Block-ordered rows, with each block's rows in key order.
pub struct BlockRows<'file> {
    pages: Pages<'file>,
    decoding: Decoding,
    blocks: RangeInclusive<u32>,
    prefix: Option<Vec<u8>>,
    reverse: bool,
    scanned: Option<(u32, Vec<u8>)>,
    chrono: BlockScan,
    bound: PassBound,
}

impl fmt::Debug for BlockRows<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("BlockRows")
            .field("blocks", &self.blocks)
            .field("reverse", &self.reverse)
            .finish_non_exhaustive()
    }
}

/// The block of version `version` of `loaded`, from `base`, the first block of its array's
/// segment or of the region.
fn block_at(loaded: &Loaded, array: Option<usize>, base: u32, version: usize) -> u32 {
    match array {
        Some(array) => base + loaded.resolved(array).layout.offset(narrow(version)),
        None => base + loaded.header.block(loaded.held.bytes(), version),
    }
}

/// The first version of `loaded` whose block `before` does not hold for.
fn first_version<F: Fn(u32) -> bool>(
    loaded: &Loaded,
    array: Option<usize>,
    base: u32,
    versions: usize,
    before: F,
) -> usize {
    crate::file::raw::paged::partition(versions, |version| {
        before(block_at(loaded, array, base, version))
    })
}

fn version_of(array: Option<usize>, version: usize) -> Version {
    match array {
        Some(array) => Version::Array { array, index: narrow(version) },
        None => Version::Inline(version),
    }
}

fn narrow(version: usize) -> u32 {
    u32::try_from(version).expect("an array indexes by u32")
}

fn exhausted(_: std::collections::TryReserveError) -> StoreError {
    StoreError::OutOfMemory
}

/// What bounds a block-order pass.
#[derive(Debug, Clone, Copy)]
enum PassBound {
    /// A query's batch, `BATCH_ROWS` and `BATCH_BYTES`.
    Batch,
    /// What the budget the reader was opened with leaves beside the reader, its entries taking
    /// their rows' share of what a pass of every row holds.
    Budget,
}

/// What a block-order pass over a region is sized from.
struct Parts {
    /// The region's rows, at most 32-bit many.
    rows: usize,
    /// Its largest row's arena bytes.
    row: usize,
    /// What a pass holds whatever its rows: its two keys and its per-block counts.
    fixed: usize,
    /// The arena bytes a pass of every row holds, estimated from the decoded pages, each run's
    /// key and each row's payload head.
    all: usize,
    /// The arena bytes a pass of every row holds at most: `all` with each Array page counted at
    /// [`crate::file::raw::paged::SEGMENT`] times its bytes. A pass rebuilds each version
    /// in full, at most one per block in the segment, each no larger than the stored array.
    most: usize,
}

/// What a block-order pass over a region with `descriptor` is sized from.
fn parts(descriptor: &Descriptor) -> Result<Parts, StoreError> {
    let Descriptor { kind, domain, counts, maxima, dictionary: _, sections: _ } = descriptor;
    let key = KEY_LEN + crate::file::raw::paged::widen(maxima.key);
    let row = crate::file::raw::paged::widen(length(
        key + size(crate::file::raw::paged::native_len(*kind, u64::from(maxima.value)))?,
    )?);
    let blocks = crate::file::raw::paged::widen(domain.last - domain.first) + 1;
    let fixed = 2 * crate::file::raw::paged::widen(maxima.key) + blocks * size_of::<u32>();
    let head = size(crate::file::raw::paged::native_len(*kind, 1))?.saturating_sub(1);
    let rows = size(counts.rows)?;
    let arrays = size(counts.array_pages)?.saturating_mul(crate::file::raw::paged::ARRAY_PAGE);
    let rest = size(counts.pages)?
        .saturating_mul(crate::file::raw::paged::PAGE)
        .saturating_add(size(counts.runs)?.saturating_mul(key))
        .saturating_add(rows.saturating_mul(head));
    let (all, most) = (
        rest.saturating_add(arrays),
        rest.saturating_add(
            arrays.saturating_mul(crate::file::raw::paged::widen(crate::file::raw::paged::SEGMENT)),
        ),
    );
    Ok(Parts { rows: rows.min(crate::file::raw::paged::widen(u32::MAX)), row, fixed, all, most })
}

/// A block-order pass's room within `bound`: the rows it keeps at most, the arena bytes of their
/// keys and payloads, never below its largest row's, and what it holds beside them.
fn batch(pages: &Pages<'_>, bound: PassBound) -> Result<(usize, usize, usize), StoreError> {
    let Parts { rows, row, fixed, all, most } = parts(pages.descriptor())?;
    let (capacity, arena) = match bound {
        PassBound::Batch => (rows.min(BATCH_ROWS), all.min(BATCH_BYTES).max(row)),
        PassBound::Budget => {
            let held = pages.row_required()?.checked_add(fixed + row);
            let Some(spare) = held.and_then(|held| pages.budget.checked_sub(held)) else {
                return Err(StoreError::InsufficientMemory);
            };
            let capacity = rows.min((spare / ENTRY.saturating_add(all / rows.max(1))).max(1));
            let Some(left) = spare.checked_sub(capacity * ENTRY) else {
                return Err(StoreError::InsufficientMemory);
            };
            (capacity, most.max(row).min(row + left))
        }
    };
    Ok((capacity, arena.min(crate::file::raw::paged::widen(u32::MAX)), fixed))
}

/// What a budgeted block-order reader of a region with `descriptor` holds at least, its reader
/// beside a pass of one row, and what a pass of every row adds by the descriptor's estimate.
pub(crate) fn budget_need(descriptor: &Descriptor) -> Result<(usize, usize), StoreError> {
    let Parts { rows, row, fixed, all, most: _ } = parts(descriptor)?;
    let Some(least) = size(descriptor.row_workspace()?)?.checked_add(fixed + row + ENTRY) else {
        return Err(StoreError::InsufficientMemory);
    };
    Ok((least, rows.saturating_mul(ENTRY).saturating_add(all)))
}

/// What one block-order pass holds: its entries and arena, its per-block counts, the last
/// delivered row's key and the read's.
fn pass_byte_len(pages: &Pages<'_>, bound: PassBound) -> Result<usize, StoreError> {
    let (rows, arena, fixed) = batch(pages, bound)?;
    Ok(rows * ENTRY + arena + fixed)
}

/// A pass beside the reader that fills it, for a caller whose one allowance holds both.
fn scan_bytes(pages: &Pages<'_>, bound: PassBound) -> Result<usize, StoreError> {
    let Some(total) = pages.row_required()?.checked_add(pass_byte_len(pages, bound)?) else {
        return Err(StoreError::InvalidOrder);
    };
    Ok(total)
}

impl Pages<'_> {
    /// Bounds one owned row, a key-order page and the chronological cursor, from the
    /// descriptor.
    pub(crate) fn row_bounds(&self) -> Result<crate::file::raw::RowBounds, StoreError> {
        let maxima = &self.descriptor().maxima;
        let kind = self.descriptor().kind;
        let maximum = size(
            u64::from(maxima.key)
                + crate::file::raw::paged::native_len(kind, u64::from(maxima.value)),
        )?;
        let page = self
            .row_required()?
            .checked_add(maximum)
            .and_then(|bytes| bytes.checked_add(size_of::<Row>()));
        let Some(page) = page else { return Err(StoreError::InvalidOrder) };
        let chronological = u64::try_from(scan_bytes(self, PassBound::Batch)?)
            .expect("a workspace size fits 64 bits");
        Ok(crate::file::raw::RowBounds { maximum, page, chronological })
    }
}

fn row_bytes(workspace: usize, bytes: u64) -> Result<usize, StoreError> {
    let total =
        workspace.checked_add(size(bytes)?).and_then(|bytes| bytes.checked_add(size_of::<Row>()));
    let Some(total) = total else { return Err(StoreError::InvalidExtent) };
    Ok(total)
}

impl<'file> KeyRows<'file> {
    pub(crate) fn new(
        pages: Pages<'file>,
        blocks: RangeInclusive<u32>,
        prefix: Option<Vec<u8>>,
    ) -> Self {
        Self {
            pages,
            decoding: Decoding::default(),
            blocks,
            prefix,
            from_key: Bound::Unbounded,
            to_key: Bound::Unbounded,
            latest: false,
            exact: false,
            keyed: Keyed::default(),
        }
    }

    /// The reader's workspace for filling rows: the current run borrows its page or assembled
    /// header, and a row's value is copied into it page by page.
    pub(crate) fn key_scan_bytes(&self) -> Result<usize, StoreError> {
        self.pages.row_required()
    }

    pub(crate) fn seek_key(&mut self, from: Bound<Vec<u8>>) {
        self.exact = false;
        self.from_key = from;
        self.to_key = Bound::Unbounded;
        self.reset_keyed();
    }

    pub(crate) fn seek_versions(&mut self, key: Vec<u8>) {
        self.exact = true;
        self.from_key = Bound::Included(key.clone());
        self.to_key = Bound::Included(key);
        self.reset_keyed();
    }

    pub(crate) fn latest(&mut self) {
        self.latest = true;
        self.keyed.next = None;
    }

    /// Each matching key once, without its value. Work follows page metadata and the runs on
    /// overlapping pages, with binary version positioning. Overlapping spans can require
    /// testing every run even when the block has few writes.
    pub(crate) fn changed_key(
        &mut self,
        cancelled: &dyn Fn() -> bool,
    ) -> Result<ControlFlow<(), Option<Vec<u8>>>, StoreError> {
        if cancelled() {
            return Ok(ControlFlow::Break(()));
        }
        // Bound: skip one unchanged run until a changed key or the end of the scan.
        loop {
            match self.next_run_with::<false>(cancelled)? {
                ControlFlow::Break(()) => return Ok(ControlFlow::Break(())),
                ControlFlow::Continue(false) => return Ok(ControlFlow::Continue(None)),
                ControlFlow::Continue(true) => {}
            }
            // reason: the run walk just positioned this run within the key bounds.
            let run = self.keyed.run.as_ref().expect("the run walk positioned a run");
            if run.changed(&mut self.pages, &mut self.decoding, &self.blocks)? {
                let key = Vec::from(run.key());
                self.skip_run();
                return Ok(ControlFlow::Continue(Some(key)));
            }
            self.skip_run();
        }
    }

    /// A merge reuses the decoder without evicting another stream's current page.
    pub(crate) fn take_decoder(&mut self) -> Option<zstd::zstd_safe::DCtx<'static>> {
        self.decoding.context.take()
    }

    pub(crate) fn restore_decoder(&mut self, decoder: Option<zstd::zstd_safe::DCtx<'static>>) {
        self.decoding.context = decoder;
    }

    /// The next key at or after `from` with a version in the cursor's blocks, its copy charged
    /// first.
    pub(crate) fn key_in<F: FnMut(usize) -> Result<(), StoreError>>(
        &mut self,
        from: &Bound<&[u8]>,
        reserve: &mut F,
        cancelled: &dyn Fn() -> bool,
    ) -> Result<Option<Vec<u8>>, StoreError> {
        // Bound: skip one run before the lower bound until a qualifying key or exhaustion.
        loop {
            if cancelled() || self.next_key()?.is_none() {
                return Ok(None);
            }
            // reason: next_key found a row in the current run.
            let key = self.keyed.run.as_ref().expect("next_key found a current run").key();
            let before = match *from {
                Bound::Unbounded => false,
                Bound::Included(from) => key < from,
                Bound::Excluded(from) => key <= from,
            };
            if !before {
                // reason: the copy of the key is charged before it is allocated.
                if !key.is_empty() {
                    reserve(key.len())?;
                }
                return Ok(Some(Vec::from(key)));
            }
            self.skip_run();
        }
    }

    /// Bytes the next page needs, or `None` when the cursor is exhausted.
    pub fn required(&mut self) -> Result<Option<usize>, StoreError> {
        self.required_with(None)
    }

    pub(crate) fn version(&mut self) -> Result<Option<u32>, StoreError> {
        Ok(self.next_key()?.map(|next| next.block))
    }

    pub(crate) fn required_with(
        &mut self,
        cancelled: Option<&dyn Fn() -> bool>,
    ) -> Result<Option<usize>, StoreError> {
        if cancelled.is_some_and(|cancelled| cancelled()) {
            return Ok(None);
        }
        let ControlFlow::Continue(Some(next)) =
            self.next_key_with(&|| cancelled.is_some_and(|cancelled| cancelled()))?
        else {
            return Ok(None);
        };
        // reason: next_key_with found a row in the current run.
        let key = self.keyed.run.as_ref().expect("next_key_with found a current run");
        let key = u64::try_from(key.key().len()).expect("a key length fits 64 bits");
        row_bytes(
            self.key_scan_bytes()?,
            key + crate::file::raw::paged::native_len(self.pages.descriptor().kind, next.len),
        )
        .map(Some)
    }

    /// Reads the next page of rows within `allowance` bytes, or `None` when exhausted.
    pub fn read(&mut self, allowance: usize) -> Result<Option<Vec<Row>>, StoreError> {
        self.project::<Row>(allowance)
    }

    pub(crate) fn project<R: StorageRow>(
        &mut self,
        allowance: usize,
    ) -> Result<Option<Vec<R>>, StoreError> {
        let Some(required) = self.required()? else { return Ok(None) };
        Workspace::bounded(allowance).hold(required)?;
        self.read_key::<R>(allowance).map(Some)
    }

    fn reset_keyed(&mut self) {
        self.keyed = Keyed::default();
    }

    /// The walk position of the first run at or after the cursor's key bound and prefix.
    fn start(&mut self) -> Result<Option<At>, StoreError> {
        if self.exact {
            // reason: seek_versions sets the exact key and its inclusive lower bound together.
            let Bound::Included(key) = &self.from_key else {
                unreachable!("an exact cursor has an inclusive key bound")
            };
            let found = self
                .pages
                .find(&mut self.decoding, key)
                .map_err(|error| self.pages.error(error))?;
            let Some(mut loaded) = found else { return Ok(None) };
            self.pages
                .resolve(&mut self.decoding, &mut loaded)
                .map_err(|error| self.pages.error(error))?;
            let at = loaded.at;
            self.keyed.run = Some(loaded);
            return Ok(Some(at));
        }
        let from = match (&self.from_key, &self.prefix) {
            (Bound::Unbounded, None) => None,
            (Bound::Unbounded, Some(prefix)) => Some(prefix.as_slice()),
            (Bound::Included(key) | Bound::Excluded(key), None) => Some(key.as_slice()),
            (Bound::Included(key) | Bound::Excluded(key), Some(prefix)) => {
                Some(key.as_slice().max(prefix.as_slice()))
            }
        };
        let from = match (&self.from_key, from) {
            (Bound::Excluded(key), Some(from)) if from == key.as_slice() => Bound::Excluded(from),
            (_, Some(from)) => Bound::Included(from),
            (_, None) => Bound::Unbounded,
        };
        let index = self.pages.index();
        if index.len() == 0 {
            return Ok(None);
        }
        let page = match from {
            Bound::Included(key) | Bound::Excluded(key) => index.seek(key),
            Bound::Unbounded => None,
        };
        let page = match page {
            Some(page) => page,
            None => index.first_fenced(),
        };
        let (first, last) = index.blocks(page);
        if first > *self.blocks.end() || last < *self.blocks.start() {
            return Ok(Some(At { page: length(page)?, run: 0 }));
        }
        self.pages.walk_from(&mut self.decoding, &from)
    }

    fn skip_run(&mut self) {
        self.keyed.next = None;
        if let Some(run) = self.keyed.run.take() {
            self.keyed.at = if self.exact { None } else { run.next };
            self.keyed.index = 0;
            if self.keyed.at.is_none() {
                self.keyed.done = true;
            }
        }
    }

    fn select(&self, run: &Loaded) -> Option<Next> {
        let domain = self.pages.descriptor().domain;
        let first = domain.first;
        let (start, end) = (*self.blocks.start(), *self.blocks.end());
        if self.latest {
            let span = end.checked_sub(first)?;
            let index = run.from(u64::from(span) + 1, domain).checked_sub(1)?;
            let (offset, len) = run.version(index, domain);
            let block = first + offset;
            return if self.blocks.contains(&block) {
                Some(Next { index, block, len })
            } else {
                None
            };
        }
        let from = self.keyed.index.max(run.from(u64::from(start.saturating_sub(first)), domain));
        for index in from..run.count() {
            let (offset, len) = run.version(index, domain);
            let block = first + offset;
            if block > end {
                break;
            }
            if self.blocks.contains(&block) {
                return Some(Next { index, block, len });
            }
        }
        None
    }

    fn next_key(&mut self) -> Result<Option<Next>, StoreError> {
        // reason: this caller supplies a cancellation predicate that is always false.
        let ControlFlow::Continue(next) = self.next_key_with(&|| false)? else {
            unreachable!("an uncancelled key read continues")
        };
        Ok(next)
    }

    fn next_key_with(
        &mut self,
        cancelled: &dyn Fn() -> bool,
    ) -> Result<ControlFlow<(), Option<Next>>, StoreError> {
        if cancelled() {
            return Ok(ControlFlow::Break(()));
        }
        if let Some(next) = self.keyed.next {
            return Ok(ControlFlow::Continue(Some(next)));
        }
        // Bound: skip one run without a selected version until a row or the end of the scan.
        loop {
            match self.next_run_with::<true>(cancelled)? {
                ControlFlow::Break(()) => return Ok(ControlFlow::Break(())),
                ControlFlow::Continue(false) => return Ok(ControlFlow::Continue(None)),
                ControlFlow::Continue(true) => {}
            }
            // reason: the value walk resolves arrays when it loads this run.
            let run = self.keyed.run.as_ref().expect("the run walk positioned a run");
            match self.select(run) {
                Some(next) => {
                    self.keyed.next = Some(next);
                    return Ok(ControlFlow::Continue(Some(next)));
                }
                None => self.skip_run(),
            }
        }
    }

    fn next_run_with<const RESOLVE_ARRAYS: bool>(
        &mut self,
        cancelled: &dyn Fn() -> bool,
    ) -> Result<ControlFlow<(), bool>, StoreError> {
        if self.keyed.done || self.blocks.is_empty() {
            return Ok(ControlFlow::Continue(false));
        }
        if !self.keyed.started {
            self.keyed.at = self.start()?;
            self.keyed.started = true;
        }
        // Bound: skip a page or a run until a key qualifies or the range ends.
        loop {
            if cancelled() {
                return Ok(ControlFlow::Break(()));
            }
            if self.keyed.run.is_none() {
                let Some(at) = self.keyed.at else {
                    self.keyed.done = true;
                    return Ok(ControlFlow::Continue(false));
                };
                let index = self.pages.index();
                let page = size(u64::from(at.page))?;
                let (first, last) = index.blocks(page);
                if first > *self.blocks.end() || last < *self.blocks.start() {
                    let next = match index.next_fenced(page) {
                        Some(next) => Some(At { page: length(next)?, run: 0 }),
                        None => None,
                    };
                    self.keyed.at = next;
                    self.keyed.index = 0;
                    continue;
                }
                let mut run = self.pages.placed(&mut self.decoding, at)?;
                if RESOLVE_ARRAYS {
                    self.pages
                        .resolve(&mut self.decoding, &mut run)
                        .map_err(|error| self.pages.error(error))?;
                }
                self.keyed.run = Some(run);
            }
            // reason: the scan fills an empty run slot before reaching the key.
            let run = self.keyed.run.as_ref().expect("the run was loaded above");
            let key = run.key();
            if let Some(prefix) = &self.prefix
                && !key.starts_with(prefix)
            {
                if key > prefix.as_slice() {
                    self.keyed.done = true;
                    return Ok(ControlFlow::Continue(false));
                }
                self.skip_run();
                continue;
            }
            let past = match &self.to_key {
                Bound::Unbounded => false,
                Bound::Included(to) => key > to.as_slice(),
                Bound::Excluded(to) => key >= to.as_slice(),
            };
            if past {
                self.keyed.done = true;
                return Ok(ControlFlow::Continue(false));
            }
            let before = match &self.from_key {
                Bound::Unbounded => false,
                Bound::Included(from) => key < from.as_slice(),
                Bound::Excluded(from) => key <= from.as_slice(),
            };
            if before {
                self.skip_run();
                continue;
            }
            return Ok(ControlFlow::Continue(true));
        }
    }

    fn consume(&mut self, next: &Next) {
        self.keyed.next = None;
        if self.latest {
            self.skip_run();
        } else {
            self.keyed.index = next.index + 1;
        }
    }

    fn read_key<R: StorageRow>(&mut self, allowance: usize) -> Result<Vec<R>, StoreError> {
        let limit = if self.exact { 1 } else { crate::file::raw::paged::ROWS };
        let output = allowance.saturating_sub(self.key_scan_bytes()?);
        let mut rows = Vec::new();
        let mut used: usize = 0;
        // Bound: append one row until the row limit, byte budget or end of input.
        while rows.len() < limit && used < output {
            let Some(next) = self.next_key()? else { break };
            // reason: next_key found a row in the current run.
            let key_len =
                self.keyed.run.as_ref().expect("next_key found a current run").key().len();
            let bytes = key_len
                + size(crate::file::raw::paged::native_len(
                    self.pages.descriptor().kind,
                    next.len,
                ))?
                + size_of::<R>();
            if used + bytes > output {
                break;
            }
            // reason: next_key found a row in the current run.
            let run = self.keyed.run.as_ref().expect("next_key found a current run");
            let key = run.key();
            let row = R::filled(
                key,
                next.block,
                size(crate::file::raw::paged::native_len(self.pages.descriptor().kind, next.len))?,
                output - used,
                |buffer| {
                    self.pages.native_into(&mut self.decoding, run, run.at(next.index), buffer)
                },
            )?;
            used += key_len + row.bytes() + size_of::<R>();
            rows.push(row);
            self.consume(&next);
        }
        if rows.is_empty() {
            return Err(StoreError::MalformedPage);
        }
        Ok(rows)
    }
}

/// Rows of one pass that its reader holds and has not copied.
impl<'file> BlockRows<'file> {
    pub(crate) fn new(
        pages: Pages<'file>,
        blocks: RangeInclusive<u32>,
        prefix: Option<Vec<u8>>,
        direction: Direction,
    ) -> Self {
        Self {
            pages,
            decoding: Decoding::default(),
            blocks,
            prefix,
            reverse: direction == Direction::Reverse,
            scanned: None,
            chrono: BlockScan::default(),
            bound: PassBound::Batch,
        }
    }

    /// Rows of `blocks` in block order whose passes hold what the budget `pages` were opened with
    /// leaves beside the reader, so a region whose rows fit it is read once.
    pub(crate) fn budgeted(pages: Pages<'file>, blocks: RangeInclusive<u32>) -> Self {
        let mut rows = Self::new(pages, blocks, None, Direction::Forward);
        rows.bound = PassBound::Budget;
        rows
    }

    pub(crate) fn reads(&self) -> &Reads {
        &self.pages.reads
    }

    /// What a pass holds, where another charge holds the reader.
    pub(crate) fn pass_bytes(&self) -> Result<usize, StoreError> {
        pass_byte_len(&self.pages, self.bound)
    }

    /// What a pass and the reader hold, where the caller's allowance is their only charge.
    pub(crate) fn block_scan_bytes(&self) -> Result<usize, StoreError> {
        scan_bytes(&self.pages, self.bound)
    }

    pub(crate) fn take_scanned(&mut self) -> Option<(u32, Vec<u8>)> {
        self.scanned.take()
    }

    pub(crate) fn take_block_scan(&mut self) -> Result<(BlockScan, usize), StoreError> {
        let bytes = self.pass_bytes()?;
        Ok((mem::take(&mut self.chrono), bytes))
    }

    pub(crate) fn restore_block_scan(&mut self, scan: BlockScan) {
        self.chrono = scan;
    }

    /// Bytes the next row and its slot take beside its pass, or `None` when cancelled or
    /// exhausted.
    pub(crate) fn next_bytes(
        &mut self,
        cancelled: &dyn Fn() -> bool,
    ) -> Result<Option<usize>, StoreError> {
        if cancelled() {
            return Ok(None);
        }
        let next = self.next_entry()?;
        Ok(next.map(|kept| {
            self.chrono.key(kept).len()
                + crate::file::raw::paged::widen(kept.len)
                + size_of::<Row>()
        }))
    }

    /// Reads the next page of rows within `allowance` bytes, or `None` when exhausted.
    pub fn read(&mut self, allowance: usize) -> Result<Option<Vec<Row>>, StoreError> {
        self.project::<Row>(allowance)
    }

    pub(crate) fn project<R: StorageRow>(
        &mut self,
        allowance: usize,
    ) -> Result<Option<Vec<R>>, StoreError> {
        let Some(next) = self.next_bytes(&|| false)? else { return Ok(None) };
        let left = allowance.checked_sub(self.block_scan_bytes()?);
        let Some(output) = left.filter(|output| next <= *output) else {
            return Err(StoreError::InsufficientMemory);
        };
        self.read_block::<R>(output).map(Some)
    }

    pub(crate) fn count_storage(
        &mut self,
        exact: Option<&[u8]>,
        active: Option<&dyn Fn() -> bool>,
    ) -> Result<usize, StoreError> {
        if self.chrono.started || self.chrono.after.is_some() {
            return Err(StoreError::InvalidCursor);
        }
        let domain = self.pages.descriptor().domain;
        let mut pass = Pass {
            window: Window {
                reverse: self.reverse,
                start: (*self.blocks.start()).max(domain.first),
                end: (*self.blocks.end()).min(domain.last),
            },
            capacity: 0,
            limit: 0,
            scan: BlockScan::default(),
            head: None,
            top: 0,
            cut: None,
            counted: Some(Counting { count: 0, exact, active }),
        };
        self.walk::<true>(&mut pass)?;
        Ok(pass.counted.expect("a checked pass keeps its count").count)
    }

    /// The next selected block.
    pub(crate) fn block(&mut self) -> Result<Option<u32>, StoreError> {
        Ok(self.next_entry()?.map(|kept| kept.block))
    }

    /// Resumes block-order delivery after the logical position (block, key).
    pub(crate) fn seek_after(&mut self, block: u32, key: &[u8]) {
        self.chrono.after = Some((block, Vec::from(key)));
        self.chrono.order.clear();
        self.chrono.minor = 0;
        self.chrono.last = false;
        self.chrono.started = false;
    }

    /// Visits the rows of block `number`, the next in block order, each as its key and native
    /// payload.
    pub(crate) fn visit_block<F: FnMut(&[u8], &[u8]) -> Result<(), StoreError>>(
        &mut self,
        number: u32,
        receive: &mut F,
    ) -> Result<(), StoreError> {
        // Bound: advance one row until the block changes or the scan ends.
        while let Some(kept) = self.next_entry()?.filter(|kept| kept.block == number) {
            receive(self.chrono.key(kept), self.chrono.payload(kept))?;
            self.chrono.minor += 1;
        }
        Ok(())
    }

    /// Visits the pass's next rows, at most `limit`, as versions of the region's payload kind.
    pub(crate) fn visit(
        &mut self,
        limit: usize,
        exact: Option<&[u8]>,
        receive: &mut crate::import::cursor::Receive<'_>,
    ) -> Result<(), StoreError> {
        let kind = self.pages.descriptor().kind;
        let scan = &self.chrono;
        let start = scan.minor;
        let end = start.saturating_add(limit).min(scan.order.len());
        let selected = scan.order.get(start..end).ok_or(StoreError::MalformedPage)?;
        let Some(&last) = selected.last() else { return Err(StoreError::MalformedPage) };
        let last = scan.get(last);
        let mut rows = selected
            .iter()
            .map(|index| scan.get(*index))
            .filter(|kept| exact.is_none_or(|key| key == scan.key(*kept)))
            .map(|kept| {
                crate::file::Version::native(kind, scan.key(kept), kept.block, scan.payload(kept))
            });
        let read = if start == 0 { scan.order.len() } else { 0 };
        receive(&mut rows, read)?;
        self.scanned = Some((last.block, Vec::from(scan.key(last))));
        self.chrono.minor = end;
        Ok(())
    }

    /// Reads the next rows of one pass, which past the first stay within `output_bytes` with
    /// their slots.
    pub(crate) fn read_block<R: StorageRow>(
        &mut self,
        output_bytes: usize,
    ) -> Result<Vec<R>, StoreError> {
        let mut rows = Vec::new();
        let mut used: usize = 0;
        let mut last = None;
        // A read ends with its pass, whose arena holds the last row's key.
        // Bound: append one row until the pass ends or the row or byte limit is reached.
        while rows.len() < crate::file::raw::paged::ROWS
            && (rows.is_empty() || self.chrono.minor < self.chrono.order.len())
        {
            let Some(kept) = self.next_entry()? else { break };
            let (key, payload) = (self.chrono.key(kept), self.chrono.payload(kept));
            let bytes = key.len() + payload.len() + size_of::<R>();
            if !rows.is_empty() && used + bytes > output_bytes {
                break;
            }
            let row = R::filled(
                key,
                kept.block,
                payload.len(),
                output_bytes.saturating_sub(used),
                |buffer| {
                    buffer.extend_from_slice(payload);
                    Ok(())
                },
            )?;
            used += bytes;
            rows.push(row);
            self.chrono.minor += 1;
            last = Some(kept);
        }
        let Some(last) = last else { return Err(StoreError::MalformedPage) };
        self.scanned = None;
        let mut key = Vec::new();
        key.try_reserve_exact(self.chrono.key(last).len()).map_err(exhausted)?;
        key.extend_from_slice(self.chrono.key(last));
        self.scanned = Some((last.block, key));
        Ok(rows)
    }

    /// Keeps the next rows in block order after `after` within the pass's room, and orders them.
    fn fill(&mut self) -> Result<(), StoreError> {
        let (capacity, limit, _) = batch(&self.pages, self.bound)?;
        let domain = self.pages.descriptor().domain;
        let mut scan = mem::take(&mut self.chrono);
        scan.started = true;
        // The blocks a pass can deliver: the cursor's within the region, from `after` on.
        let (mut start, mut end) =
            ((*self.blocks.start()).max(domain.first), (*self.blocks.end()).min(domain.last));
        if let Some((block, _)) = &scan.after {
            if self.reverse {
                end = end.min(*block);
            } else {
                start = start.max(*block);
            }
        }
        let window = Window { reverse: self.reverse, start, end };
        scan.kept.clear();
        scan.arena.clear();
        scan.kept.try_reserve_exact(capacity).map_err(exhausted)?;
        scan.order.try_reserve_exact(capacity).map_err(exhausted)?;
        scan.counts.try_reserve_exact(window.ranks()).map_err(exhausted)?;
        scan.arena.try_reserve_exact(limit).map_err(exhausted)?;
        let mut pass =
            Pass { window, capacity, limit, scan, head: None, top: 0, cut: None, counted: None };
        self.walk::<false>(&mut pass)?;
        pass.scan.sort(window);
        pass.scan.minor = 0;
        pass.scan.last = pass.cut.is_none();
        self.chrono = pass.scan;
        Ok(())
    }

    /// Reads once each page whose block span meets the pass's blocks before its cut, and keeps
    /// the rows of its runs that the pass has room for.
    fn walk<const COUNT: bool>(&mut self, pass: &mut Pass<'_>) -> Result<(), StoreError> {
        let index = self.pages.index();
        let mut page = match self.prefix.as_deref() {
            _ if index.len() == 0 || pass.window.start > pass.window.end => None,
            Some(prefix) if self.pages.past(&Bound::Included(prefix)) => None,
            // A prefix before the first fence, the region's first key, starts at the first
            // page.
            Some(prefix) => Some(match index.seek(prefix) {
                Some(page) => page,
                None => index.first_fenced(),
            }),
            None => Some(index.first_fenced()),
        };
        // Bound: advance one fenced page until the prefix, pass or file ends.
        'pages: while let Some(at) = page {
            if COUNT {
                let active = pass.counted.as_ref().and_then(|counted| counted.active);
                crate::import::require_active(active)?;
            }
            let fences = self.pages.index();
            page = fences.next_fenced(at);
            let Some((low, high)) = pass.bounds() else { break };
            let (min, max) = fences.blocks(at);
            if max < low || min > high {
                continue;
            }
            // reason: a Header page holds one run.
            let runs = match fences.part(at) {
                crate::file::raw::paged::Part::Runs => usize::MAX,
                crate::file::raw::paged::Part::Header
                | crate::file::raw::paged::Part::More
                | crate::file::raw::paged::Part::Values => 1,
            };
            for run in 0..runs {
                let loaded = self
                    .pages
                    .load(&mut self.decoding, at, run)
                    .map_err(|error| self.pages.error(error))?;
                let Some(loaded) = loaded else { break };
                match self.prefix.as_deref() {
                    Some(prefix) if !loaded.key().starts_with(prefix) && loaded.key() > prefix => {
                        break 'pages;
                    }
                    Some(prefix) if !loaded.key().starts_with(prefix) => continue,
                    Some(_) | None => {}
                }
                self.keep_run::<COUNT>(pass, loaded)?;
            }
        }
        Ok(())
    }

    /// Keeps the versions of one run within the pass: its inline versions, then its array in
    /// each segment the pass's blocks meet. An entry with an array in a segment holds no inline
    /// version there.
    fn keep_run<const COUNT: bool>(
        &mut self,
        pass: &mut Pass<'_>,
        mut loaded: Loaded,
    ) -> Result<(), StoreError> {
        if COUNT && pass.counted.as_ref().is_some_and(|counted| counted.excludes(loaded.key())) {
            return Ok(());
        }
        pass.head = None;
        let domain = self.pages.descriptor().domain;
        let Some((start, end)) = pass.bounds() else { return Ok(()) };
        self.keep_versions::<COUNT>(pass, &loaded, None, domain.first, start, end)?;
        for array in 0..loaded.arrays.len() {
            let from =
                crate::file::raw::paged::segment_start(domain, loaded.array(array).place.segment);
            let Some((low, high)) = pass.bounds() else { break };
            let (first, last) =
                (low.max(from), high.min(from + (crate::file::raw::paged::SEGMENT - 1)));
            if first > last {
                continue;
            }
            self.pages
                .resolve_one(&mut self.decoding, &mut loaded, array)
                .map_err(|error| self.pages.error(error))?;
            self.keep_versions::<COUNT>(pass, &loaded, Some(array), from, first, last)?;
        }
        Ok(())
    }

    /// Keeps the versions of `loaded`'s inline run, or of its array `array`, whose blocks count
    /// from `base` and lie inside `low` to `high`, in delivery order, until the pass is full.
    fn keep_versions<const COUNT: bool>(
        &mut self,
        pass: &mut Pass<'_>,
        loaded: &Loaded,
        array: Option<usize>,
        base: u32,
        low: u32,
        high: u32,
    ) -> Result<(), StoreError> {
        let key = loaded.key();
        let versions = match array {
            Some(array) => size(u64::from(loaded.resolved(array).layout.versions()))?,
            None => loaded.header.count(),
        };
        // The first version in delivery order at or past `low` (`high` in reverse).
        let lower = first_version(loaded, array, base, versions, |block| {
            if pass.window.reverse { block <= high } else { block < low }
        });
        let mut order = if pass.window.reverse { 0..lower } else { lower..versions };
        // The side of the last delivered key on which rows of its block are still to come.
        let onward = if pass.window.reverse { Ordering::Less } else { Ordering::Greater };
        // Bound: take one version from the delivery end until the range or pass ends.
        loop {
            let version = if pass.window.reverse { order.next_back() } else { order.next() };
            let Some(version) = version else { break };
            let block = block_at(loaded, array, base, version);
            if block < low || block > high {
                break;
            }
            if let Some((after, last)) = &pass.scan.after
                && block == *after
                && key.cmp(last.as_slice()) != onward
            {
                continue;
            }
            let rank = pass.window.rank(block);
            if pass.excludes(rank) {
                break;
            }
            if COUNT {
                pass.counted.as_mut().expect("a count pass keeps its count").version()?;
                continue;
            }
            let version = version_of(array, version);
            let len = size(crate::file::raw::paged::native_len(
                self.pages.descriptor().kind,
                loaded.len(version),
            ))?;
            // The rows after a cut leave the pass before this row is built, until it fits beside
            // those left or is kept alone; a full pass whose rows all precede it ends here. A
            // shrink can drop the run's key, so its need is counted again each time.
            // Bound: each shrink drops a kept row until the new row fits or is excluded.
            while !pass.scan.kept.is_empty()
                && (pass.scan.kept.len() >= pass.capacity
                    || pass.scan.arena.len()
                        + len
                        + if pass.head.is_none() { KEY_LEN + key.len() } else { 0 }
                        > pass.limit)
            {
                if rank > pass.top || (rank == pass.top && !pass.window.reverse) {
                    pass.cut = Some(rank);
                    return Ok(());
                }
                pass.shrink(rank, len + KEY_LEN + key.len());
                if pass.excludes(rank) {
                    return Ok(());
                }
            }
            let arena = &mut pass.scan.arena;
            let run = match pass.head {
                Some(run) => run,
                None => {
                    let run = offset(arena.len());
                    arena.extend(length(key.len())?.to_le_bytes());
                    arena.extend_from_slice(key);
                    pass.head = Some(run);
                    run
                }
            };
            let payload = arena.len();
            self.pages.native_into(&mut self.decoding, loaded, version, arena)?;
            let stored = offset(arena.len() - payload);
            pass.scan.kept.push(Kept { block, key: run, payload: offset(payload), len: stored });
            pass.top = pass.top.max(rank);
        }
        Ok(())
    }

    /// The next row in block order, filling the next pass once the current one is delivered.
    fn next_entry(&mut self) -> Result<Option<Kept>, StoreError> {
        if self.blocks.is_empty() {
            return Ok(None);
        }
        if self.chrono.minor == self.chrono.order.len() {
            if self.chrono.started && self.chrono.last {
                return Ok(None);
            }
            if let Some(&delivered) = self.chrono.order.last() {
                let delivered = self.chrono.get(delivered);
                self.chrono.after = Some((delivered.block, Vec::from(self.chrono.key(delivered))));
            }
            self.fill()?;
        }
        Ok(self.chrono.order.get(self.chrono.minor).map(|index| self.chrono.get(*index)))
    }
}

#[cfg(test)]
mod tests {
    use shukuzo_core::merkle::StorageBytes;

    use crate::file::raw::paged::rows::KeyRows;

    impl KeyRows<'_> {
        pub(crate) fn reads(&self) -> &crate::file::raw::paged::rows::Reads {
            &self.pages.reads
        }

        pub(crate) fn decoded_bytes(&self) -> usize {
            self.decoding.context.iter().map(zstd::zstd_safe::DCtx::sizeof).sum::<usize>()
                + self.pages.dictionary.iter().map(|dictionary| dictionary.sizeof()).sum::<usize>()
                + self.pages.last.iter().map(|(_, page)| page.len()).sum::<usize>()
                + self.pages.last_array.iter().flatten().map(|(_, page)| page.len()).sum::<usize>()
                + self.keyed.run.iter().map(|run| run.held.len()).sum::<usize>()
        }

        pub(crate) const fn reads_mut(&mut self) -> &mut crate::file::raw::paged::rows::Reads {
            self.pages.reads_mut()
        }
    }

    #[test]
    fn key_changes_use_full_array_headers_without_payload_pages() {
        let value = vec![7; 3_000];
        let source = (32..64)
            .map(|block| {
                crate::file::raw::storage(b"key", block, Some(StorageBytes::inline(&value)), 8192)
                    .unwrap()
            })
            .collect::<Vec<_>>();
        let (file, descriptor) = crate::file::raw::paged::tests::segment(
            &source,
            crate::file::Domain { first: 32, last: 63 },
        );
        assert_eq!(descriptor.counts.arrays, 1);
        let mut rows =
            KeyRows::new(crate::file::raw::paged::tests::open(&file, &descriptor), 40..=40, None);
        assert_eq!(
            rows.changed_key(&|| false).unwrap(),
            core::ops::ControlFlow::Continue(Some(b"key".to_vec()))
        );
        assert_eq!(
            rows.reads().unit_decodes,
            1,
            "the Keys page names a full array covering block 40"
        );
    }

    #[test]
    fn key_changes_compare_array_bitmaps_and_inline_versions_with_written_rows() {
        let value = vec![7; 3_000];
        let mut source = Vec::new();
        for (key, first, step) in [(b"a", 32, 1), (b"b", 32, 2), (b"c", 33, 2)] {
            for block in (first..64).step_by(step) {
                source.push(
                    crate::file::raw::storage(key, block, Some(StorageBytes::inline(&value)), 8192)
                        .unwrap(),
                );
            }
        }
        for (block, value) in [(36, b"v".as_slice()), (60, b"vv".as_slice())] {
            source.push(
                crate::file::raw::storage(b"d", block, Some(StorageBytes::inline(value)), 8192)
                    .unwrap(),
            );
        }
        let (file, descriptor) = crate::file::raw::paged::tests::segment(
            &source,
            crate::file::Domain { first: 32, last: 63 },
        );
        assert_eq!(descriptor.counts.arrays, 3);
        for (blocks, decoded) in [
            (32..=32, 1),
            (33..=33, 2),
            (40..=40, 3),
            (60..=60, 3),
            (63..=63, 1),
            (32..=33, 1),
            (40..=41, 3),
            (64..=64, 0),
        ] {
            let expected = source
                .iter()
                .filter(|row| blocks.contains(&row.block))
                .map(|row| row.key().to_vec())
                .collect::<std::collections::BTreeSet<_>>()
                .into_iter()
                .collect::<Vec<_>>();
            let mut rows = KeyRows::new(
                crate::file::raw::paged::tests::open(&file, &descriptor),
                blocks.clone(),
                None,
            );
            let mut actual = Vec::new();
            while let core::ops::ControlFlow::Continue(Some(key)) =
                rows.changed_key(&|| false).unwrap()
            {
                actual.push(key);
            }
            assert_eq!(actual, expected, "blocks {blocks:?}");
            assert_eq!(rows.reads().unit_decodes, decoded, "blocks {blocks:?}");
        }
    }

    #[test]
    fn key_changes_decode_only_pages_overlapping_the_blocks() {
        let key = |number: u32| [[0x44; 32].as_slice(), &number.to_be_bytes()].concat();
        let value = vec![7; 4096];
        let source = (0_u32..96)
            .map(|number| {
                let block = match number {
                    0..32 => 32,
                    32..64 => 40,
                    _ => 63,
                };
                crate::file::raw::storage(
                    &key(number),
                    block,
                    Some(StorageBytes::inline(&value)),
                    8192,
                )
                .unwrap()
            })
            .collect::<Vec<_>>();
        let (file, descriptor, _) = crate::file::raw::paged::tests::written(
            &source,
            crate::file::Domain { first: 32, last: 63 },
        );
        let pages = crate::file::raw::paged::tests::open(&file, &descriptor);
        let index = pages.index();
        let overlapping = (0..index.len())
            .filter(|page| {
                let (first, last) = index.blocks(*page);
                first <= 40 && last >= 40
            })
            .count();
        assert!(overlapping > 0 && overlapping < index.len());
        let mut rows = KeyRows::new(pages, 40..=40, None);
        rows.seek_key(core::ops::Bound::Included(key(3)));
        let mut actual = Vec::new();
        loop {
            let from = match actual.last() {
                Some(key) => core::ops::Bound::Excluded(Vec::as_slice(key)),
                None => core::ops::Bound::Unbounded,
            };
            let Some(key) = rows.key_in(&from, &mut |_| Ok(()), &|| false).unwrap() else {
                break;
            };
            actual.push(key);
        }
        assert_eq!(actual, (32..64).map(key).collect::<Vec<_>>());
        assert_eq!(rows.reads().unit_decodes, overlapping as u64);
    }

    #[test]
    fn seek_versions_matches_point_reads() {
        let source = (0_u32..64)
            .flat_map(|key| {
                (32..64).map(move |block| {
                    crate::file::raw::storage(
                        &(key * 2).to_be_bytes(),
                        block,
                        Some(StorageBytes::inline(&block.to_le_bytes())),
                        1024,
                    )
                    .unwrap()
                })
            })
            .collect::<Vec<_>>();
        let (file, descriptor) = crate::file::raw::paged::tests::segment(
            &source,
            crate::file::Domain { first: 32, last: 63 },
        );
        for selected in [0_u32, 62, 126, 63, 127] {
            let key = selected.to_be_bytes();
            let mut point = crate::file::raw::paged::tests::open(&file, &descriptor);
            let expected = (32..64)
                .filter_map(|block| {
                    let (written, value) = point.version(&key, block).unwrap()?;
                    let bytes = value.storage().map(|value| value.bytes.to_vec());
                    Some((written, bytes))
                })
                .collect::<Vec<_>>();
            let mut rows = KeyRows::new(
                crate::file::raw::paged::tests::open(&file, &descriptor),
                32..=63,
                None,
            );
            rows.seek_versions(key.to_vec());
            let mut actual = Vec::new();
            while let Some(required) = rows.required().unwrap() {
                for row in rows.read(required).unwrap().unwrap() {
                    assert_eq!(row.key(), key);
                    actual.push((
                        row.block,
                        crate::file::storage(row.payload())
                            .unwrap()
                            .map(|value| value.bytes.to_vec()),
                    ));
                }
            }
            assert_eq!(actual, expected);
        }
    }
}
