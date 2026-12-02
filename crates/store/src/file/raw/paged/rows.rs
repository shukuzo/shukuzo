//! Key- and block-order rows over a paged region.
//!
//! Key order walks runs. Block order delivers in passes: each walks the runs whose pages' block
//! spans can hold the next rows and keeps the next rows in block order, keys and payloads
//! copied, within `BATCH_ROWS` and `BATCH_BYTES`.

use core::cmp::Ordering;
use core::ops::{Bound, ControlFlow, RangeInclusive};
use core::{fmt, mem};

use crate::StoreError;
use crate::file::raw::paged::{At, Loaded, Pages, ROWS, SEGMENT, Version, native_len};
use crate::file::raw::{Reads, Row, StorageRow, Workspace, length, size};
use crate::generation::Direction;

/// Counts one decoded key-order run, for the tests that prove how many runs a read decodes.
fn count_run() {
    cfg_select! {
        test => tests::KEY_RUNS.set(tests::KEY_RUNS.get() + 1),
        _ => {}
    }
}

/// Counts one version a key-order reader walked, for the tests that prove how many it walks.
pub(crate) fn count_version() {
    cfg_select! {
        test => tests::KEY_VERSIONS.set(tests::KEY_VERSIONS.get() + 1),
        _ => {}
    }
}

/// The next key-order run and version, valid for the file identity that returned them; `None`
/// once delivery ended.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct Position {
    at: Option<At>,
    index: u64,
    done: bool,
}

impl Position {
    pub(crate) fn done(&self) -> bool {
        self.done
    }
}

/// A key-order reader's last decoded page and current run, carried between the readers of one
/// file identity.
#[derive(Default)]
pub(crate) struct Decoded {
    page: Option<(usize, crate::cache::Frame)>,
    run: Option<Loaded>,
}

impl Decoded {
    /// The decoded bytes the carried page and run share.
    pub(crate) fn bytes(&self) -> usize {
        let page = match &self.page {
            Some((_, page)) => page.len(),
            None => 0,
        };
        let run = match &self.run {
            Some(loaded) => loaded.held.len(),
            None => 0,
        };
        page + run
    }
}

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

/// Rows one block-order pass keeps at most.
pub(crate) const BATCH_ROWS: usize = 1 << 14;
/// Key and payload bytes one block-order pass keeps at most; a larger row is kept alone.
pub(crate) const BATCH_BYTES: usize = 2 << 20;

/// A version's place in block delivery order, each word complemented in reverse, so the next row
/// is least.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
struct Delivery {
    /// The version's block.
    block: u32,
    /// The page its run starts on.
    page: u32,
    /// Its run on that page.
    run: u32,
}

/// One version a block-order pass keeps: its key and native payload, and its place in delivery
/// order.
struct Selected {
    order: Delivery,
    block: u32,
    key: usize,
    row: Vec<u8>,
}

const _: () = assert!(
    size_of::<Selected>()
        == size_of::<Delivery>() + size_of::<u32>() + size_of::<usize>() + size_of::<Vec<u8>>(),
    "a selected row has no padding beyond its fields"
);

impl Selected {
    fn key(&self) -> &[u8] {
        self.row.split_at_checked(self.key).expect("a selected row holds its key").0
    }

    fn payload(&self) -> &[u8] {
        self.row.split_at_checked(self.key).expect("a selected row holds its key").1
    }
}

impl PartialEq for Selected {
    fn eq(&self, other: &Self) -> bool {
        self.order == other.order
    }
}

impl Eq for Selected {}

impl PartialOrd for Selected {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for Selected {
    fn cmp(&self, other: &Self) -> Ordering {
        self.order.cmp(&other.order)
    }
}

/// Block-order progress: the last delivered or sought (block, key), and the current pass's rows
/// in delivery order with how many were delivered. It owns no file or pruning identity.
#[derive(Default)]
pub(crate) struct BlockScan {
    started: bool,
    after: Option<(u32, Vec<u8>)>,
    batch: Vec<Selected>,
    minor: usize,
    /// Whether the current pass kept every row after `after`.
    last: bool,
}

/// One block-order pass while it fills: the blocks it can deliver, the rows it keeps and the
/// least order it dropped, which every kept row precedes and after which no row is kept.
struct Pass<'active> {
    reverse: bool,
    capacity: usize,
    limit: usize,
    start: u32,
    end: u32,
    after: Option<(u32, Vec<u8>)>,
    kept: std::collections::BinaryHeap<Selected>,
    bytes: usize,
    cut: Option<Delivery>,
    counted: Option<Counting<'active>>,
}

struct Counting<'active> {
    count: usize,
    payload: Vec<u8>,
    exact: Option<&'active [u8]>,
    active: Option<&'active dyn Fn() -> bool>,
}

impl Counting<'_> {
    fn version(
        &mut self,
        pages: &mut Pages<'_>,
        run: &Loaded,
        version: Version,
        length: usize,
    ) -> Result<(), StoreError> {
        crate::import::require_active(self.active)?;
        self.payload.clear();
        if length > self.payload.capacity() {
            return Err(StoreError::MalformedPage);
        }
        pages.native_into(run, version, &mut self.payload)?;
        if self.exact.is_none_or(|exact| exact == run.key()) {
            let _ = crate::file::storage(&self.payload)?;
            self.count = self.count.checked_add(1).ok_or(StoreError::CountOverflow)?;
        }
        Ok(())
    }
}

impl Pass<'_> {
    /// The block of a delivery order.
    fn block_of(&self, order: Delivery) -> u32 {
        if self.reverse { !order.block } else { order.block }
    }
}

/// Key-ordered rows, with each key's versions in block order.
pub struct KeyRows<'file> {
    pages: Pages<'file>,
    blocks: RangeInclusive<u32>,
    prefix: Option<Vec<u8>>,
    from_key: Bound<Vec<u8>>,
    to_key: Bound<Vec<u8>>,
    latest: bool,
    exact: bool,
    windows: Option<Vec<RangeInclusive<u32>>>,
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
    blocks: RangeInclusive<u32>,
    prefix: Option<Vec<u8>>,
    reverse: bool,
    scanned: Option<(u32, Vec<u8>)>,
    chrono: BlockScan,
}

impl fmt::Debug for BlockRows<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("BlockRows")
            .field("blocks", &self.blocks)
            .field("reverse", &self.reverse)
            .finish_non_exhaustive()
    }
}

fn run_index(index: usize) -> u64 {
    u64::try_from(index).expect("a run index fits 64 bits")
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
fn first_version(
    loaded: &Loaded,
    array: Option<usize>,
    base: u32,
    versions: usize,
    before: impl Fn(u32) -> bool,
) -> usize {
    super::partition(versions, |version| before(block_at(loaded, array, base, version)))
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

/// The rows one pass of `pages` keeps at most, the key and payload bytes they keep at most (a
/// larger row is kept alone), and the largest row.
fn batch(pages: &Pages<'_>) -> Result<(usize, usize, usize), StoreError> {
    let rows = size(pages.descriptor().rows())?;
    let maxima = &pages.descriptor().maxima;
    let kind = pages.descriptor().kind;
    let row = size(u64::from(maxima.key) + native_len(kind, u64::from(maxima.value)))?;
    let bytes = rows.saturating_mul(row).min(BATCH_BYTES);
    Ok((rows.min(BATCH_ROWS), bytes, row))
}

/// What one block-order pass holds: its entries with its kept rows, which with the row it builds
/// beside them stay within the pass's byte bound or are that one row alone, its own position, the
/// last delivered row's key, and the read's.
fn pass_size(pages: &Pages<'_>) -> Result<usize, StoreError> {
    let (rows, bytes, row) = batch(pages)?;
    let key = size(u64::from(pages.descriptor().maxima.key))?;
    let total = rows
        .checked_mul(size_of::<Selected>())
        .and_then(|entries| entries.checked_add(bytes.max(row)))
        .and_then(|kept| kept.checked_add(key))
        .and_then(|kept| kept.checked_add(key));
    let Some(total) = total else { return Err(StoreError::InvalidOrder) };
    Ok(total)
}

/// A pass beside the reader that fills it, for a caller whose one allowance holds both.
fn scan_bytes(pages: &Pages<'_>) -> Result<usize, StoreError> {
    let Some(total) = pages.row_required()?.checked_add(pass_size(pages)?) else {
        return Err(StoreError::InvalidOrder);
    };
    Ok(total)
}

/// Whether `run` has a version in `blocks` inside one of `windows`.
fn changed_in(
    run: &Loaded,
    pages: &mut Pages<'_>,
    blocks: &RangeInclusive<u32>,
    windows: &[RangeInclusive<u32>],
) -> Result<bool, StoreError> {
    for window in windows {
        let within = (*window.start()).max(*blocks.start())..=(*window.end()).min(*blocks.end());
        if run.changed(pages, &within)? {
            return Ok(true);
        }
    }
    Ok(false)
}

impl Pages<'_> {
    /// Bounds one owned row, a key-order page and the chronological cursor, from the
    /// descriptor.
    pub(crate) fn row_bounds(&self) -> Result<crate::file::raw::RowBounds, StoreError> {
        let maxima = &self.descriptor().maxima;
        let kind = self.descriptor().kind;
        let maximum = size(u64::from(maxima.key) + native_len(kind, u64::from(maxima.value)))?;
        let page = self
            .row_required()?
            .checked_add(maximum)
            .and_then(|bytes| bytes.checked_add(size_of::<Row>()));
        let Some(page) = page else { return Err(StoreError::InvalidOrder) };
        let chronological =
            u64::try_from(scan_bytes(self)?).expect("a workspace size fits 64 bits");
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
            blocks,
            prefix,
            from_key: Bound::Unbounded,
            to_key: Bound::Unbounded,
            latest: false,
            exact: false,
            windows: None,
            keyed: Keyed::default(),
        }
    }

    pub(crate) fn reads(&self) -> &Reads {
        &self.pages.reads
    }

    fn reset_keyed(&mut self) {
        self.keyed = Keyed::default();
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

    pub(crate) fn position(&self) -> Position {
        if self.keyed.done {
            return Position { at: None, index: 0, done: true };
        }
        match (self.keyed.next, &self.keyed.run) {
            (Some(next), Some(run)) => {
                Position { at: Some(run.at), index: run_index(next.index), done: false }
            }
            _ => Position { at: self.keyed.at, index: run_index(self.keyed.index), done: false },
        }
    }

    pub(crate) fn resume(&mut self, position: &Position) -> Result<(), StoreError> {
        self.reset_keyed();
        self.keyed.started = true;
        if position.done {
            self.keyed.done = true;
            return Ok(());
        }
        self.keyed.at = match position.at {
            Some(at) => Some(at),
            None => self.start()?,
        };
        self.keyed.index = size(position.index)?;
        Ok(())
    }

    /// The walk position of the first run at or after the cursor's key bound and prefix.
    fn start(&mut self) -> Result<Option<At>, StoreError> {
        if self.exact {
            // reason: seek_versions sets the exact key and its inclusive lower bound together.
            let Bound::Included(key) = &self.from_key else {
                unreachable!("an exact cursor has an inclusive key bound")
            };
            let found = self.pages.find(key).map_err(|error| self.pages.error(error))?;
            let Some(mut loaded) = found else { return Ok(None) };
            self.pages.resolve(&mut loaded).map_err(|error| self.pages.error(error))?;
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
        self.pages.walk_from(&from)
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

    fn inside(&self, block: u32) -> bool {
        self.blocks.contains(&block)
            && self
                .windows
                .as_ref()
                .is_none_or(|windows| windows.iter().any(|window| window.contains(&block)))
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
            return if self.inside(block) { Some(Next { index, block, len }) } else { None };
        }
        let from = self.keyed.index.max(run.from(u64::from(start.saturating_sub(first)), domain));
        for index in from..run.count() {
            let (offset, len) = run.version(index, domain);
            let block = first + offset;
            if block > end {
                break;
            }
            if self.inside(block) {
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
        loop {
            match self.next_run_with::<false>(cancelled)? {
                ControlFlow::Break(()) => return Ok(ControlFlow::Break(())),
                ControlFlow::Continue(false) => return Ok(ControlFlow::Continue(None)),
                ControlFlow::Continue(true) => {}
            }
            // reason: the run walk just positioned this run within the key bounds.
            let run = self.keyed.run.as_ref().expect("the run walk positioned a run");
            let changed = match &self.windows {
                None => run.changed(&mut self.pages, &self.blocks)?,
                Some(windows) => changed_in(run, &mut self.pages, &self.blocks, windows)?,
            };
            if changed {
                let key = Vec::from(run.key());
                self.skip_run();
                return Ok(ControlFlow::Continue(Some(key)));
            }
            self.skip_run();
        }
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
                let mut run = self.pages.placed(at)?;
                count_run();
                if RESOLVE_ARRAYS {
                    self.pages.resolve(&mut run).map_err(|error| self.pages.error(error))?;
                }
                self.keyed.run = Some(run);
            }
            // reason: loaded above.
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

    /// Takes the reader's last decoded page and current run, which a key-order caller keeps
    /// beside its [`Position`] so the next call's reader resumes without decoding them again.
    pub(crate) fn take_decoded(&mut self) -> Decoded {
        Decoded { page: self.pages.last.take(), run: self.keyed.run.take() }
    }

    /// A merge reuses the decoder without evicting another stream's current page.
    pub(crate) fn take_decoder(&mut self) -> Option<zstd::zstd_safe::DCtx<'static>> {
        self.pages.decoder.take()
    }

    pub(crate) fn restore_decoder(&mut self, decoder: Option<zstd::zstd_safe::DCtx<'static>>) {
        self.pages.decoder = decoder;
    }

    /// Gives a reader resumed at its [`Position`] what [`KeyRows::take_decoded`] took from its
    /// file identity: the run is its current run again when the position names it.
    pub(crate) fn restore_decoded(&mut self, decoded: Decoded) {
        self.pages.last = decoded.page;
        if let Some(loaded) = decoded.run
            && self.keyed.at == Some(loaded.at)
        {
            self.keyed.run = Some(loaded);
        }
    }

    /// The reader's workspace for filling rows: the current run borrows its page or assembled
    /// header, and a row's value is copied into it page by page.
    pub(crate) fn key_scan_bytes(&self) -> Result<usize, StoreError> {
        self.pages.row_required()
    }

    fn use_windows(&mut self, windows: &[RangeInclusive<u32>]) {
        if self.windows.as_deref() != Some(windows) {
            self.windows = Some(Vec::from(windows));
            self.keyed.next = None;
        }
    }

    pub(crate) fn required_in(
        &mut self,
        windows: &[RangeInclusive<u32>],
        cancelled: &dyn Fn() -> bool,
    ) -> Result<Option<usize>, StoreError> {
        self.use_windows(windows);
        self.required_with(Some(cancelled))
    }

    pub(crate) fn key_in(
        &mut self,
        windows: &[RangeInclusive<u32>],
        from: &Bound<&[u8]>,
        reserve: &mut impl FnMut(usize) -> Result<(), StoreError>,
        cancelled: &dyn Fn() -> bool,
    ) -> Result<Option<Vec<u8>>, StoreError> {
        self.use_windows(windows);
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
        row_bytes(self.key_scan_bytes()?, key + native_len(self.pages.descriptor().kind, next.len))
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

    fn read_key<R: StorageRow>(&mut self, allowance: usize) -> Result<Vec<R>, StoreError> {
        let limit = if self.exact { 1 } else { ROWS };
        let output = allowance.saturating_sub(self.key_scan_bytes()?);
        let mut rows = Vec::new();
        let mut used = 0_usize;
        while rows.len() < limit && used < output {
            let Some(next) = self.next_key()? else { break };
            // reason: next_key found a row in the current run.
            let key_len =
                self.keyed.run.as_ref().expect("next_key found a current run").key().len();
            let bytes = key_len
                + size(native_len(self.pages.descriptor().kind, next.len))?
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
                size(native_len(self.pages.descriptor().kind, next.len))?,
                output - used,
                |out| self.pages.native_into(run, run.at(next.index), out),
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
pub(crate) struct Presented<'rows, 'file> {
    reader: &'rows mut BlockRows<'file>,
    count: usize,
    bytes: usize,
}

impl Presented<'_, '_> {
    pub(crate) const fn len(&self) -> usize {
        self.count
    }

    /// The bytes of the rows' keys and payloads.
    pub(crate) const fn bytes(&self) -> usize {
        self.bytes
    }

    /// Copies the rows `keep` selects into `rows` and moves the reader past all of them.
    pub(crate) fn copy(
        self,
        keep: impl Fn(u32, &[u8]) -> bool,
        rows: &mut Vec<Row>,
    ) -> Result<(), StoreError> {
        let Self { reader, count, bytes: _ } = self;
        let chrono = &mut reader.chrono;
        for selected in chrono.batch.iter().skip(chrono.minor).take(count) {
            if keep(selected.block, selected.key()) {
                let payload = selected.payload();
                rows.push(Row::filled(
                    selected.key(),
                    selected.block,
                    payload.len(),
                    selected.row.len(),
                    |out| {
                        out.extend_from_slice(payload);
                        Ok(())
                    },
                )?);
            }
        }
        chrono.minor += count;
        reader.scanned = chrono
            .batch
            .iter()
            .take(chrono.minor)
            .next_back()
            .map(|last| (last.block, Vec::from(last.key())));
        Ok(())
    }
}

impl<'file> BlockRows<'file> {
    pub(crate) fn new(
        pages: Pages<'file>,
        blocks: RangeInclusive<u32>,
        prefix: Option<Vec<u8>>,
        direction: Direction,
    ) -> Self {
        Self {
            pages,
            blocks,
            prefix,
            reverse: direction == Direction::Reverse,
            scanned: None,
            chrono: BlockScan::default(),
        }
    }

    pub(crate) fn reads(&self) -> &Reads {
        &self.pages.reads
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

    /// What a pass holds, where another charge holds the reader.
    pub(crate) fn pass_bytes(&self) -> Result<usize, StoreError> {
        pass_size(&self.pages)
    }

    /// What a pass and the reader hold, where the caller's allowance is their only charge.
    pub(crate) fn block_scan_bytes(&self) -> Result<usize, StoreError> {
        scan_bytes(&self.pages)
    }

    /// Bytes the next page needs, or `None` when the cursor is exhausted.
    pub fn required(&mut self) -> Result<Option<usize>, StoreError> {
        let Some(selected) = self.next_entry()? else { return Ok(None) };
        let bytes = u64::try_from(selected.row.len()).expect("a row length fits 64 bits");
        row_bytes(self.block_scan_bytes()?, bytes).map(Some)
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
        Ok(self.next_entry()?.map(|selected| selected.row.len() + size_of::<Row>()))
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

    /// Keeps the next rows in block order after `after`: the least within the pass's bounds. A
    /// pass reads one segment at a time from the one holding `after`, until it is full: the pages
    /// whose block spans meet the segment, and of each entry there its array in the segment, the
    /// only array page it reads, or else its inline versions.
    fn fill(&mut self) -> Result<(), StoreError> {
        self.chrono.started = true;
        let (capacity, limit, _) = batch(&self.pages)?;
        let reverse = self.reverse;
        let domain = self.pages.descriptor().domain;
        let after = self.chrono.after.take();
        // The blocks a pass can deliver: the cursor's within the region, from `after` on.
        let (mut start, mut end) =
            ((*self.blocks.start()).max(domain.first), (*self.blocks.end()).min(domain.last));
        if let Some((block, _)) = &after {
            if reverse {
                end = end.min(*block);
            } else {
                start = start.max(*block);
            }
        }
        let mut kept = mem::take(&mut self.chrono.batch);
        kept.clear();
        kept.try_reserve_exact(capacity).map_err(exhausted)?;
        let mut pass = Pass {
            reverse,
            capacity,
            limit,
            start,
            end,
            after,
            kept: std::collections::BinaryHeap::from(kept),
            bytes: 0,
            cut: None,
            counted: None,
        };
        self.walk::<false>(&mut pass)?;
        self.chrono.batch = pass.kept.into_sorted_vec();
        self.chrono.minor = 0;
        self.chrono.last = pass.cut.is_none();
        self.chrono.after = pass.after;
        Ok(())
    }

    pub(crate) fn count_storage(
        &mut self,
        exact: Option<&[u8]>,
        active: Option<&dyn Fn() -> bool>,
    ) -> Result<usize, StoreError> {
        if self.chrono.started || self.chrono.after.is_some() {
            return Err(StoreError::InvalidCursor);
        }
        let (_, _, largest) = batch(&self.pages)?;
        let mut payload = Vec::new();
        payload.try_reserve_exact(largest).map_err(exhausted)?;
        let domain = self.pages.descriptor().domain;
        let mut pass = Pass {
            reverse: self.reverse,
            capacity: 0,
            limit: 0,
            start: (*self.blocks.start()).max(domain.first),
            end: (*self.blocks.end()).min(domain.last),
            after: None,
            kept: std::collections::BinaryHeap::new(),
            bytes: 0,
            cut: None,
            counted: Some(Counting { count: 0, payload, exact, active }),
        };
        self.walk::<true>(&mut pass)?;
        Ok(pass.counted.expect("a checked pass keeps its count").count)
    }

    fn walk<const COUNT: bool>(&mut self, pass: &mut Pass<'_>) -> Result<(), StoreError> {
        let (start, end, reverse) = (pass.start, pass.end, pass.reverse);
        let mut segment = if start > end {
            None
        } else if reverse {
            Some(end / SEGMENT)
        } else {
            Some(start / SEGMENT)
        };
        while let Some(current) = segment {
            self.fill_segment::<COUNT>(pass, current)?;
            let (from, to) = (current * SEGMENT, current * SEGMENT + (SEGMENT - 1));
            // A full pass ends at its cut; later segments hold only rows after it.
            segment = match (pass.cut, reverse) {
                (Some(_), _) => None,
                (None, false) => {
                    if to < end {
                        Some(current + 1)
                    } else {
                        None
                    }
                }
                (None, true) => {
                    if from > start {
                        Some(current - 1)
                    } else {
                        None
                    }
                }
            };
        }
        Ok(())
    }

    /// Keeps the rows of every run of one segment that the pass has room for.
    fn fill_segment<const COUNT: bool>(
        &mut self,
        pass: &mut Pass<'_>,
        current: u32,
    ) -> Result<(), StoreError> {
        let first = self.pages.descriptor().domain.first;
        let (from, to) = (current * SEGMENT, current * SEGMENT + (SEGMENT - 1));
        // The segment's index among the region's, which names its arrays.
        let relative = current - first / SEGMENT;
        let index = self.pages.index();
        let mut page = match self.prefix.as_deref() {
            _ if index.len() == 0 => None,
            Some(prefix) if self.pages.past(&Bound::Included(prefix)) => None,
            // A prefix before the first fence, the region's first key, starts at the first
            // page.
            Some(prefix) => Some(match index.seek(prefix) {
                Some(page) => page,
                None => index.first_fenced(),
            }),
            None => Some(index.first_fenced()),
        };
        'pages: while let Some(at) = page {
            if COUNT {
                let active = pass.counted.as_ref().and_then(|counted| counted.active);
                crate::import::require_active(active)?;
            }
            let fences = self.pages.index();
            page = fences.next_fenced(at);
            // The blocks a kept row can still be in: the pass's within the segment, before
            // the cut.
            let (mut low, mut high) = (pass.start.max(from), pass.end.min(to));
            if let Some(cut) = pass.cut {
                if pass.reverse {
                    low = low.max(pass.block_of(cut));
                } else {
                    high = high.min(pass.block_of(cut));
                }
            }
            let (min, max) = fences.blocks(at);
            if max < low || min > high {
                continue;
            }
            // reason: a Header page holds one run.
            let runs = match fences.part(at) {
                super::Part::Runs => usize::MAX,
                super::Part::Header | super::Part::More | super::Part::Values => 1,
            };
            for run in 0..runs {
                let loaded = self.pages.load(at, run).map_err(|error| self.pages.error(error))?;
                let Some(loaded) = loaded else { break };
                match self.prefix.as_deref() {
                    Some(prefix) if !loaded.key().starts_with(prefix) && loaded.key() > prefix => {
                        break 'pages;
                    }
                    Some(prefix) if !loaded.key().starts_with(prefix) => continue,
                    Some(_) | None => {}
                }
                self.keep_run::<COUNT>(pass, loaded, relative, from, low, high)?;
            }
        }
        Ok(())
    }

    /// Keeps the versions of one run inside the blocks `low` to `high` of segment `relative`
    /// that begins at block `from`, in delivery order, until the pass is full.
    fn keep_run<const COUNT: bool>(
        &mut self,
        pass: &mut Pass<'_>,
        mut loaded: Loaded,
        relative: u32,
        from: u32,
        low: u32,
        high: u32,
    ) -> Result<(), StoreError> {
        let first = self.pages.descriptor().domain.first;
        let kind = self.pages.descriptor().kind;
        // An entry with an array in the segment holds no inline version there.
        let array = loaded.arrays.iter().position(|array| array.place.segment == relative);
        if let Some(array) = array {
            self.pages.resolve_one(&mut loaded, array).map_err(|error| self.pages.error(error))?;
        }
        let key = loaded.key();
        let versions = match array {
            Some(array) => size(u64::from(loaded.resolved(array).layout.versions()))?,
            None => loaded.header.count(),
        };
        let base = if array.is_some() { from } else { first };
        // The first version in delivery order at or past `low` (`high` in reverse).
        let lower = first_version(&loaded, array, base, versions, |block| {
            if pass.reverse { block <= high } else { block < low }
        });
        let mut order = if pass.reverse { 0..lower } else { lower..versions };
        // The side of the last delivered key on which rows of its block are still to come.
        let onward = if pass.reverse { Ordering::Less } else { Ordering::Greater };
        loop {
            let version = if pass.reverse { order.next_back() } else { order.next() };
            let Some(version) = version else { break };
            let block = block_at(&loaded, array, base, version);
            if block < low || block > high {
                break;
            }
            if let Some((after, last)) = &pass.after
                && block == *after
                && key.cmp(last.as_slice()) != onward
            {
                continue;
            }
            let place = if pass.reverse {
                Delivery { block: !block, page: !loaded.at.page, run: !loaded.at.run }
            } else {
                Delivery { block, page: loaded.at.page, run: loaded.at.run }
            };
            if pass.cut.is_some_and(|cut| place >= cut) {
                break;
            }
            let version = version_of(array, version);
            let length = size(native_len(kind, loaded.len(version)))?;
            if COUNT {
                let counted = pass.counted.as_mut().expect("a count has payload workspace");
                counted.version(&mut self.pages, &loaded, version, length)?;
                continue;
            }
            let cost = key.len() + length;
            // The rows after this one leave the pass before its row is built, until it
            // fits beside those left or is kept alone; a full pass whose last row
            // precedes it ends here.
            while let Some(worst) = pass.kept.peek()
                && (pass.kept.len() == pass.capacity || pass.bytes + cost > pass.limit)
            {
                if worst.order < place {
                    pass.cut = Some(place);
                    return Ok(());
                }
                // reason: the heap holds the row just peeked.
                let dropped = pass.kept.pop().expect("the heap holds the row just peeked");
                pass.bytes -= dropped.row.len();
                pass.cut = Some(match pass.cut {
                    Some(cut) => cut.min(dropped.order),
                    None => dropped.order,
                });
            }
            let mut row = Vec::new();
            row.try_reserve_exact(cost).map_err(exhausted)?;
            row.extend_from_slice(key);
            self.pages.native_into(&loaded, version, &mut row)?;
            pass.bytes += row.len();
            pass.kept.push(Selected { order: place, block, key: key.len(), row });
        }
        Ok(())
    }

    /// The next row in block order, filling the next pass once the current one is delivered.
    fn next_entry(&mut self) -> Result<Option<&Selected>, StoreError> {
        if self.blocks.is_empty() {
            return Ok(None);
        }
        if self.chrono.minor == self.chrono.batch.len() {
            if self.chrono.started && self.chrono.last {
                return Ok(None);
            }
            if let Some(delivered) = self.chrono.batch.last() {
                self.chrono.after = Some((delivered.block, Vec::from(delivered.key())));
            }
            self.fill()?;
        }
        Ok(self.chrono.batch.get(self.chrono.minor))
    }

    /// The next selected block.
    pub(crate) fn block(&mut self) -> Result<Option<u32>, StoreError> {
        Ok(self.next_entry()?.map(|selected| selected.block))
    }

    /// Resumes block-order delivery after the logical position (block, key).
    pub(crate) fn seek_after(&mut self, block: u32, key: &[u8]) {
        self.chrono.after = Some((block, Vec::from(key)));
        self.chrono.batch.clear();
        self.chrono.minor = 0;
        self.chrono.last = false;
        self.chrono.started = false;
    }

    pub(crate) fn visit_storage(
        &mut self,
        limit: usize,
        exact: Option<&[u8]>,
        receive: &mut crate::import::cursor::Receive<'_>,
    ) -> Result<(), StoreError> {
        let start = self.chrono.minor;
        let end = start.saturating_add(limit).min(self.chrono.batch.len());
        let selected = self.chrono.batch.get(start..end).ok_or(StoreError::MalformedPage)?;
        let count = selected.len();
        let Some(last) = selected.last() else { return Err(StoreError::MalformedPage) };
        let mut rows = selected
            .iter()
            .filter(|row| exact.is_none_or(|key| key == row.key()))
            .map(|row| crate::file::Version::checked(row.key(), row.block, row.payload()));
        let read = if start == 0 { self.chrono.batch.len() } else { 0 };
        receive(&mut rows, read)?;
        self.scanned = Some((last.block, Vec::from(last.key())));
        self.chrono.minor = start + count;
        Ok(())
    }

    /// The pass's next rows, at most `rows`, which with their slots stay within `bytes` past the
    /// first. The pass holds them, so their lengths are known and none is copied yet.
    pub(crate) fn present(
        &mut self,
        rows: core::num::NonZeroUsize,
        bytes: usize,
    ) -> Result<Presented<'_, 'file>, StoreError> {
        let _ = self.next_entry()?;
        let (mut count, mut used) = (0, 0);
        for selected in self.chrono.batch.iter().skip(self.chrono.minor).take(rows.get()) {
            let next = used + selected.row.len();
            if count != 0 && next + (count + 1) * size_of::<Row>() > bytes {
                break;
            }
            (count, used) = (count + 1, next);
        }
        Ok(Presented { reader: self, count, bytes: used })
    }

    /// Reads the next rows, which past the first stay within `output_bytes` with their slots.
    pub(crate) fn read_block<R: StorageRow>(
        &mut self,
        output_bytes: usize,
    ) -> Result<Vec<R>, StoreError> {
        let mut rows = Vec::new();
        let mut used = 0_usize;
        while rows.len() < ROWS {
            if self.next_entry()?.is_none() {
                break;
            }
            let selected =
                self.chrono.batch.get(self.chrono.minor).expect("next_entry found a selected row");
            let bytes = selected.row.len() + size_of::<R>();
            if !rows.is_empty() && used + bytes > output_bytes {
                break;
            }
            let payload = selected.payload();
            let row = R::filled(
                selected.key(),
                selected.block,
                payload.len(),
                output_bytes.saturating_sub(used),
                |out| {
                    out.extend_from_slice(payload);
                    Ok(())
                },
            )?;
            self.scanned = None;
            let mut key = Vec::new();
            key.try_reserve_exact(row.key().len()).map_err(exhausted)?;
            key.extend_from_slice(row.key());
            self.scanned = Some((selected.block, key));
            used += bytes;
            rows.push(row);
            self.chrono.minor += 1;
        }
        if rows.is_empty() {
            return Err(StoreError::MalformedPage);
        }
        Ok(rows)
    }
}

#[cfg(test)]
mod tests {
    use crate::file::raw::paged::rows::KeyRows;
    use crate::file::raw::paged::tests::reader::LOADS;
    use crate::file::raw::paged::tests::{open, segment};
    use crate::file::raw::storage;
    use shukuzo_core::merkle::StorageBytes;

    std::thread_local! {
        #[expect(
            clippy::disallowed_types,
            reason = "a per-thread counter of runs a test reader decoded, read back by the same thread"
        )]
        pub(super) static KEY_RUNS: core::cell::Cell<usize> = const { core::cell::Cell::new(0) };
        #[expect(
            clippy::disallowed_types,
            reason = "a per-thread counter of versions a test reader walked, read back by the same thread"
        )]
        pub(super) static KEY_VERSIONS: core::cell::Cell<usize> = const { core::cell::Cell::new(0) };
    }

    impl KeyRows<'_> {
        pub(crate) fn key_counts() -> (usize, usize) {
            (KEY_RUNS.get(), KEY_VERSIONS.get())
        }

        pub(crate) fn decoded_bytes(&self) -> usize {
            self.pages.decoder.iter().map(zstd::zstd_safe::DCtx::sizeof).sum::<usize>()
                + self.pages.dictionary.iter().map(|dictionary| dictionary.sizeof()).sum::<usize>()
                + self.pages.last.iter().map(|(_, page)| page.len()).sum::<usize>()
                + self.pages.last_array.iter().map(|(_, page)| page.len()).sum::<usize>()
                + self.keyed.run.iter().map(|run| run.held.len()).sum::<usize>()
        }
    }

    #[test]
    fn key_changes_use_full_array_headers_without_payload_pages() {
        let value = vec![7; 3_000];
        let source = (32..64)
            .map(|block| storage(b"key", block, Some(StorageBytes::inline(&value)), 8192).unwrap())
            .collect::<Vec<_>>();
        let (file, descriptor) = segment(&source, crate::file::Domain { first: 32, last: 63 });
        assert_eq!(descriptor.counts.arrays, 1);
        let mut rows = KeyRows::new(open(&file, &descriptor), 40..=40, None);
        let before = KeyRows::key_counts();
        assert_eq!(
            rows.changed_key(&|| false).unwrap(),
            core::ops::ControlFlow::Continue(Some(b"key".to_vec()))
        );
        assert_eq!(
            rows.reads().unit_decodes,
            1,
            "the Keys page names a full array covering block 40"
        );
        let after = KeyRows::key_counts();
        assert_eq!((after.0 - before.0, after.1 - before.1), (1, 1));
    }

    #[test]
    fn key_changes_compare_array_bitmaps_and_inline_versions_with_written_rows() {
        let value = vec![7; 3_000];
        let mut source = Vec::new();
        for (key, first, step) in [(b"a", 32, 1), (b"b", 32, 2), (b"c", 33, 2)] {
            for block in (first..64).step_by(step) {
                source.push(storage(key, block, Some(StorageBytes::inline(&value)), 8192).unwrap());
            }
        }
        for (block, value) in [(36, b"v".as_slice()), (60, b"vv".as_slice())] {
            source.push(storage(b"d", block, Some(StorageBytes::inline(value)), 8192).unwrap());
        }
        let (file, descriptor) = segment(&source, crate::file::Domain { first: 32, last: 63 });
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
            let mut rows = KeyRows::new(open(&file, &descriptor), blocks.clone(), None);
            let mut actual = Vec::new();
            while let core::ops::ControlFlow::Continue(Some(key)) =
                rows.changed_key(&|| false).unwrap()
            {
                actual.push(key);
            }
            assert_eq!(actual, expected, "blocks {blocks:?}");
            assert_eq!(rows.reads().unit_decodes, decoded, "blocks {blocks:?}");
        }
        let mut rows = KeyRows::new(open(&file, &descriptor), 32..=63, None);
        rows.use_windows(&[40..=40, 41..=41]);
        let mut actual = Vec::new();
        while let core::ops::ControlFlow::Continue(Some(key)) = rows.changed_key(&|| false).unwrap()
        {
            actual.push(key);
        }
        assert_eq!(actual, [b"a".to_vec(), b"b".to_vec(), b"c".to_vec()]);
        assert_eq!(rows.reads().unit_decodes, 3);
    }

    #[test]
    fn key_changes_keep_their_page_when_transferring_the_decoder() {
        let source = (0_u32..1_200)
            .map(|key| {
                storage(
                    &key.to_be_bytes(),
                    40,
                    Some(StorageBytes::inline(&vec![key as u8; 3_000])),
                    8192,
                )
                .unwrap()
            })
            .collect::<Vec<_>>();
        let (file, descriptor, _) = crate::file::raw::paged::tests::written(
            &source,
            crate::file::Domain { first: 32, last: 63 },
        );
        assert!(descriptor.dictionary.0 > 0);
        let mut rows = KeyRows::new(open(&file, &descriptor), 40..=40, None);
        for key in 0_u32..3 {
            assert_eq!(
                rows.changed_key(&|| false).unwrap(),
                core::ops::ControlFlow::Continue(Some(key.to_be_bytes().to_vec()))
            );
            let decoder = rows.take_decoder();
            assert!(rows.decoded_bytes() > 0);
            assert!(rows.pages.dictionary.is_some());
            assert!(decoder.is_some());
            rows.restore_decoder(decoder);
        }
        assert_eq!(rows.reads().unit_decodes, 1);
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
                storage(&key(number), block, Some(StorageBytes::inline(&value)), 8192).unwrap()
            })
            .collect::<Vec<_>>();
        let (file, descriptor, _) = crate::file::raw::paged::tests::written(
            &source,
            crate::file::Domain { first: 32, last: 63 },
        );
        let pages = open(&file, &descriptor);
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
        let window = 40..=40;
        loop {
            let from = match actual.last() {
                Some(key) => core::ops::Bound::Excluded(Vec::as_slice(key)),
                None => core::ops::Bound::Unbounded,
            };
            let Some(key) = rows
                .key_in(core::slice::from_ref(&window), &from, &mut |_| Ok(()), &|| false)
                .unwrap()
            else {
                break;
            };
            actual.push(key);
        }
        assert_eq!(actual, (32..64).map(key).collect::<Vec<_>>());
        assert_eq!(rows.reads().unit_decodes, overlapping as u64);
    }

    #[test]
    fn key_changes_resolve_only_the_selected_run() {
        let source = (0_u32..64)
            .flat_map(|key| {
                (32..64).map(move |block| {
                    storage(
                        &(key * 2).to_be_bytes(),
                        block,
                        Some(StorageBytes::inline(&block.to_le_bytes())),
                        1024,
                    )
                    .unwrap()
                })
            })
            .collect::<Vec<_>>();
        let (file, descriptor) = segment(&source, crate::file::Domain { first: 32, last: 63 });
        for selected in [0_u32, 62, 126, 63, 127] {
            let key = selected.to_be_bytes();
            let mut point = open(&file, &descriptor);
            let expected = (32..64)
                .filter_map(|block| {
                    let (written, value) = point.version(&key, block).unwrap()?;
                    let bytes = value.storage().map(|value| value.bytes.to_vec());
                    Some((written, bytes))
                })
                .collect::<Vec<_>>();
            let mut rows = KeyRows::new(open(&file, &descriptor), 32..=63, None);
            rows.seek_versions(key.to_vec());
            let before = LOADS.get();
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
            assert_eq!(
                LOADS.get() - before,
                usize::from(!expected.is_empty()),
                "only the requested run is loaded for {selected}"
            );
        }
    }
}
