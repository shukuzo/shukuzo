//! Chronological change readers over the current catalogue.

use core::fmt;
use core::num::NonZeroUsize;
use core::ops::RangeInclusive;
use std::sync::Arc;

use parity_scale_codec::{Decode, Encode};
use redb::ReadTransaction;
use shukuzo_core::memory::Charge;
use shukuzo_core::merkle::{Entry, Key};

use crate::StoreError;
use crate::file::{Kind, Storage};
use crate::import::Direction;

/// The counters a file read adds up: bytes, payloads, metadata units and cache hits.
const COUNTERS: usize = 4;

pub(crate) fn ordered<I: DoubleEndedIterator>(
    rows: I,
    direction: Direction,
) -> either::Either<core::iter::Rev<I>, I> {
    match direction {
        Direction::Reverse => either::Either::Left(rows.rev()),
        Direction::Forward => either::Either::Right(rows),
    }
}

fn follows<T: Ord + ?Sized>(next: &T, previous: &T, direction: Direction) -> bool {
    next.cmp(previous)
        == match direction {
            Direction::Reverse => core::cmp::Ordering::Less,
            Direction::Forward => core::cmp::Ordering::Greater,
        }
}

/// What one file has served a cursor so far.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Decode, Encode)]
pub struct FileReads {
    /// The file read.
    pub file: crate::File,
    /// Bytes requested from the file.
    pub bytes: u64,
    /// Payloads decoded.
    pub payloads: u64,
    /// Metadata units decoded.
    pub metadata: u64,
    /// Reads answered from a cache.
    pub cached: u64,
}

const _: () = assert!(
    size_of::<FileReads>() == size_of::<crate::File>() + COUNTERS * size_of::<u64>(),
    "a file's read counts are packed without padding in the cursor's vector",
);

/// The open chronological reader of the current source, including its position.
struct FileCursor<'file> {
    position: FilePosition,
    workspace: usize,
    /// Holds the reader's workspace. The call holds the pass beside it.
    charge: Charge,
    pass_bytes: usize,
    counted: [u64; COUNTERS],
    rows: crate::file::raw::paged::rows::BlockRows<'file>,
}

struct FilePosition {
    file: crate::File,
    first: u32,
    blocks: RangeInclusive<u32>,
}

struct FileOpen {
    scanned: FilePosition,
    workspace: usize,
    charge: Charge,
}

/// Stateless logical position of a [`Rows`] cursor across pages.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Position(CursorMark);

#[derive(Debug, Clone, PartialEq, Eq)]
enum CursorMark {
    Done,
    At { first: u32, after: Option<(u32, Vec<u8>)> },
}

impl Position {
    /// Whether the cursor has passed the end of its block range.
    pub const fn is_done(&self) -> bool {
        matches!(self.0, CursorMark::Done)
    }

    /// Heap bytes retained by the position key.
    pub fn bytes(&self) -> usize {
        match &self.0 {
            CursorMark::At { first: _, after: Some((_, key)) } => key.capacity(),
            CursorMark::Done | CursorMark::At { first: _, after: None } => 0,
        }
    }
}

/// Chronological changes read through a captured publication.
pub struct Rows {
    chain: sp_core::H256,
    storage: Storage,
    prefix: Option<Vec<u8>>,
    reads: Vec<FileReads>,
    file: Option<Box<FileCursor<'static>>>,
    blocks: RangeInclusive<u32>,
    first: u32,
    direction: Direction,
    after: Option<(u32, Vec<u8>)>,
    done: bool,
    published: Arc<crate::store::Committed>,
    hold: crate::store::Hold,
}

impl fmt::Debug for Rows {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Rows")
            .field("blocks", &self.blocks)
            .field("direction", &self.direction)
            .finish_non_exhaustive()
    }
}

pub(crate) enum Source<'published> {
    File {
        kind: Kind,
        record: &'published crate::pin::Kept,
    },
    Generation(Arc<crate::generation::Generation>),
    Bodies,
    /// The capture holds no snapshot of the kind at the point.
    Missing,
}

/// What one source did.
enum Turn {
    /// It has no more rows, or was counted whole.
    Again,
    /// It answered the visit.
    Visited,
    /// No source is left.
    Ended,
}

type Versions<'row> = dyn Iterator<Item = Result<crate::file::Version<'row>, StoreError>> + 'row;
pub(crate) type Receive<'call> =
    dyn for<'row> FnMut(&mut Versions<'row>, usize) -> Result<(), StoreError> + 'call;

enum Consumer<'call> {
    /// The versions counted so far, once a source was counted.
    Count(&'call mut Option<usize>),
    Versions(&'call mut Receive<'call>),
}

impl Consumer<'_> {
    fn receive(&mut self, versions: &mut Versions<'_>, retained: usize) -> Result<(), StoreError> {
        match self {
            Self::Count(count) => {
                let mut added = 0;
                for version in versions {
                    let _ = version?;
                    added += 1;
                }
                add_count(count, added).map(drop)
            }
            Self::Versions(visit) => visit(versions, retained),
        }
    }
}

/// Adds `added` versions to `count` and returns their sum.
fn add_count(count: &mut Option<usize>, added: usize) -> Result<usize, StoreError> {
    let total = match *count {
        Some(count) => count.checked_add(added).ok_or(StoreError::CountOverflow)?,
        None => added,
    };
    *count = Some(total);
    Ok(total)
}

struct Visit<'call> {
    rows: NonZeroUsize,
    consumer: Consumer<'call>,
}

/// What one read call asks of the cursor and what a failed call must undo.
struct Call<'call> {
    admit: &'call mut Charge,
    output: &'call (dyn Fn(usize) -> Result<(), StoreError> + Sync),
    active: Option<&'call dyn Fn() -> bool>,
    cursor_bytes: usize,
    rollback_bytes: usize,
    position_saved: bool,
    original_after: Option<(u32, Vec<u8>)>,
    chronological_read: bool,
    visit: Visit<'call>,
}

/// The slots of `items` with `count` more, and the bytes of every slot held while they are made:
/// the old ones too, where the list moves.
fn grown<T>(items: &Vec<T>, count: usize) -> Result<(usize, usize), StoreError> {
    let (needed, old) = (items.len() + count, items.capacity());
    let (new, both) = if needed > old { (needed.max(2 * old), old) } else { (old, 0) };
    let bytes = (new + both).checked_mul(size_of::<T>()).ok_or(StoreError::SizeOverflow)?;
    Ok((new, bytes))
}

impl Call<'_> {
    fn cancelled(&self) -> bool {
        self.active.is_some_and(|active| !active())
    }

    /// Reserves what a source holds beside the cursor.
    fn reserve(&self, held_bytes: usize) -> Result<(), StoreError> {
        (self.output)(held_bytes)
    }
}

impl Rows {
    pub(crate) fn try_new(
        published: Arc<crate::store::Committed>,
        chain: &sp_core::H256,
        storage: Storage,
        blocks: RangeInclusive<u32>,
        hold: crate::store::Hold,
    ) -> Result<Self, StoreError> {
        if matches!(storage, Storage::Snapshot(_)) && blocks.start() != blocks.end() {
            return Err(StoreError::InvalidRange);
        }
        let first = *blocks.start();
        Ok(Self {
            chain: *chain,
            storage,
            prefix: None,
            reads: Vec::new(),
            file: None,
            blocks,
            first,
            direction: Direction::Forward,
            after: None,
            done: false,
            published,
            hold,
        })
    }

    /// The counters in file order, borrowed for the duration of a delivery.
    pub fn counters(&self) -> &[FileReads] {
        &self.reads
    }

    /// Selects block direction before the first read. Rows within one block have no public order.
    pub fn select_reverse(&mut self, direction: Direction) -> Result<(), StoreError> {
        if self.after.is_some() || self.first != self.initial() || self.done {
            return Err(StoreError::InvalidCursor);
        }
        self.direction = direction;
        self.first = self.initial();
        self.file = None;
        Ok(())
    }

    /// Positions a fresh cursor at a previously captured [`Position`] before its first read.
    pub fn resume(&mut self, position: Position) -> Result<(), StoreError> {
        if self.after.is_some() || self.first != self.initial() || self.done {
            return Err(StoreError::InvalidCursor);
        }
        match position.0 {
            CursorMark::Done => self.done = true,
            CursorMark::At { first, after } => {
                if !self.blocks.contains(&first) {
                    return Err(StoreError::InvalidCursor);
                }
                if let Some((block, _)) = &after
                    && !self.blocks.contains(block)
                {
                    return Err(StoreError::InvalidCursor);
                }
                self.first = first;
                self.after = after;
            }
        }
        self.file = None;
        Ok(())
    }

    /// Restricts rows to keys under `prefix` within the entry, before the first read.
    pub fn restrict_prefix(&mut self, prefix: Vec<u8>) -> Result<(), StoreError> {
        if self.after.is_some() || self.first != self.initial() || self.done {
            return Err(StoreError::InvalidCursor);
        }
        if !prefix.starts_with(self.entry_prefix()) {
            return Err(StoreError::InvalidPrefix);
        }
        self.prefix = Some(prefix);
        self.file = None;
        Ok(())
    }

    /// Visits one bounded delivery. Its versions borrow the selected source; the second callback
    /// argument counts newly retained rows, including any still pending. It holds at most `rows`
    /// versions. `workspace` admits temporary bytes; `output` reserves the absolute size the
    /// delivery and the cursor hold, which stays held while this cursor owns decoded snapshot
    /// tails. `active` is checked between steps. False past the last row; on refusal nothing is
    /// delivered and the position stays.
    pub fn visit<'call>(
        &mut self,
        workspace: &'call mut Charge,
        output: &'call (dyn Fn(usize) -> Result<(), StoreError> + Sync),
        active: Option<&'call dyn Fn() -> bool>,
        rows: NonZeroUsize,
        receive: &'call mut Receive<'call>,
    ) -> Result<bool, StoreError> {
        let visit = Visit { rows, consumer: Consumer::Versions(receive) };
        self.step(workspace, output, active, visit)
    }

    /// Copies one delivery into owned rows, for a reader that keeps them past the delivery. As
    /// [`Rows::visit`], with `output` reserving the copies beside what the cursor holds. None past
    /// the last row.
    #[cfg(any(test, feature = "testing"))]
    pub fn read_with(
        &mut self,
        workspace: &mut Charge,
        output: &(dyn Fn(usize) -> Result<(), StoreError> + Sync),
        active: Option<&dyn Fn() -> bool>,
    ) -> Result<Option<Vec<crate::file::Row>>, StoreError> {
        self.copied(workspace, output, active, NonZeroUsize::MIN)
    }

    /// Counts the next files of captured storage until their pages held `rows` versions, or the
    /// next open versions, without reading or owning a value: a whole region from its descriptor,
    /// a clipped one from its runs' headers. Deletions count. None past the last row.
    pub fn count_storage(
        &mut self,
        workspace: &mut Charge,
        output: &(dyn Fn(usize) -> Result<(), StoreError> + Sync),
        active: Option<&dyn Fn() -> bool>,
        rows: NonZeroUsize,
    ) -> Result<Option<usize>, StoreError> {
        if !matches!(self.entry(), Entry::Main(_) | Entry::Child(_)) {
            return Err(StoreError::InvalidCursor);
        }
        let mut count = None;
        let visit = Visit { rows, consumer: Consumer::Count(&mut count) };
        let _ = self.step(workspace, output, active, visit)?;
        Ok(count)
    }

    /// Consumes the cursor and returns its stateless logical position without cloning the key.
    pub fn into_position(mut self) -> Position {
        if self.done || !self.blocks.contains(&self.first) {
            Position(CursorMark::Done)
        } else {
            Position(CursorMark::At { first: self.first, after: self.after.take() })
        }
    }

    fn initial(&self) -> u32 {
        if self.direction == Direction::Reverse { *self.blocks.end() } else { *self.blocks.start() }
    }

    fn boundary(&self, blocks: &RangeInclusive<u32>) -> u32 {
        if self.direction == Direction::Reverse { *blocks.start() } else { *blocks.end() }
    }

    fn row_direction(&self) -> Direction {
        if matches!(self.storage, Storage::Snapshot(_)) {
            Direction::Forward
        } else {
            self.direction
        }
    }

    fn retained(&self) -> usize {
        self.reads.capacity() * size_of::<FileReads>()
            + match &self.file {
                Some(file) => size_of::<FileCursor<'_>>() + file.pass_bytes,
                None => 0,
            }
    }

    fn record_reads(&mut self, file: &crate::File, counts: &[u64; COUNTERS]) {
        if let Some(row) = self.reads.iter_mut().rev().find(|row| row.file == *file) {
            row.bytes += counts[0];
            row.payloads += counts[1];
            row.metadata += counts[2];
            row.cached += counts[3];
        }
    }

    /// As [`Rows::read_with`], for a delivery of at most `rows` versions.
    #[cfg(any(test, feature = "testing"))]
    fn copied(
        &mut self,
        workspace: &mut Charge,
        output: &(dyn Fn(usize) -> Result<(), StoreError> + Sync),
        active: Option<&dyn Fn() -> bool>,
        rows: NonZeroUsize,
    ) -> Result<Option<Vec<crate::file::Row>>, StoreError> {
        let entry = self.entry().clone();
        #[expect(
            clippy::disallowed_types,
            reason = "the visit's output callback is shared; it records the last reservation the copies grow from"
        )]
        let held = core::sync::atomic::AtomicUsize::new(0);
        let mut copied = Vec::new();
        let visited = self.visit(
            workspace,
            &|bytes: usize| {
                // reason: the callbacks share only this count; it orders no other memory.
                held.store(bytes, core::sync::atomic::Ordering::Relaxed);
                output(bytes)
            },
            active,
            rows,
            &mut |versions, _| {
                let mut bytes: usize = 0;
                for version in versions {
                    let version = version?;
                    let (slots, held_slots) = grown(&copied, 1)?;
                    let row = crate::file::raw::owned_bytes(&version, &entry)?;
                    // reason: the callbacks share only this count; it orders no other memory.
                    let total = held
                        .load(core::sync::atomic::Ordering::Relaxed)
                        .checked_add(held_slots)
                        .and_then(|total| total.checked_add(bytes))
                        .and_then(|total| total.checked_add(row))
                        .ok_or(StoreError::SizeOverflow)?;
                    output(total)?;
                    let Ok(()) = copied.try_reserve_exact(slots - copied.len()) else {
                        return Err(StoreError::OutOfMemory);
                    };
                    copied.push(crate::file::raw::owned(&version, &entry, row)?);
                    bytes += row;
                }
                Ok(())
            },
        )?;
        Ok(if visited { Some(copied) } else { None })
    }

    fn step<'call>(
        &mut self,
        admit: &'call mut Charge,
        output: &'call (dyn Fn(usize) -> Result<(), StoreError> + Sync),
        active: Option<&'call dyn Fn() -> bool>,
        visit: Visit<'call>,
    ) -> Result<bool, StoreError> {
        let original_first = self.first;
        let original_done = self.done;
        let mut call = Call {
            admit,
            output,
            active,
            cursor_bytes: 0,
            rollback_bytes: 0,
            // reason: the first advance of a call keeps the position it started from, which a
            // failed call restores.
            position_saved: false,
            original_after: None,
            chronological_read: false,
            visit,
        };
        let mut result = self.drive(&mut call);
        if result.is_ok() && call.cancelled() {
            result = Err(StoreError::QueryClosed);
        }
        if result.is_err() {
            if call.chronological_read || self.first != original_first {
                self.file = None;
            }
            self.first = original_first;
            self.done = original_done;
            if call.position_saved {
                self.after = call.original_after;
            }
        }
        result
    }

    /// Whether the call answered its visit.
    fn drive(&mut self, call: &mut Call<'_>) -> Result<bool, StoreError> {
        // Bound: a turn answers the visit or passes a source of the range.
        loop {
            match self.turn(call)? {
                Turn::Again => {}
                Turn::Visited => return Ok(true),
                Turn::Ended => return Ok(false),
            }
        }
    }

    fn turn(&mut self, call: &mut Call<'_>) -> Result<Turn, StoreError> {
        if call.cancelled() {
            return Err(StoreError::QueryClosed);
        }
        if self.done || !self.blocks.contains(&self.first) {
            return Ok(Turn::Ended);
        }
        #[expect(
            clippy::disallowed_methods,
            reason = "an unpositioned cursor keeps no current key"
        )]
        let cursor_bytes = self.after.as_ref().map_or(0, |(_, key)| key.len());
        #[expect(
            clippy::disallowed_methods,
            reason = "before crossing a source boundary there is no rollback key"
        )]
        let rollback_bytes = call.original_after.as_ref().map_or(0, |(_, key)| key.len());
        call.cursor_bytes = cursor_bytes;
        call.rollback_bytes = rollback_bytes;
        if let Some(file) = self.file.take() {
            return self.read_open(call, file);
        }
        let published = Arc::clone(&self.published);
        // reason: a reverse read still needs its range's first block; a forward one, its
        // next. Past this check every file it needs lies in `published`, so no source
        // left is the true end of its range, never a removed file.
        self.hold.check(
            &published.published,
            if self.direction == Direction::Reverse { *self.blocks.start() } else { self.first },
        )?;
        let Some((source, blocks)) = self.next_source(&published.published) else {
            self.file = None;
            self.done = true;
            return Ok(Turn::Ended);
        };
        if !matches!(&source, Source::File { kind: _, record: _ }) {
            self.file = None;
        }
        match source {
            Source::Generation(generation) => {
                let lineage = Arc::clone(published.lineage(&generation));
                self.visit_generation(call, lineage.changes(), blocks)
            }
            Source::File { kind, record } => self.read_file(call, &kind, record, blocks),
            Source::Missing => Err(StoreError::MissingHistory { block: self.first }),
            Source::Bodies => self.read_bodies(call, &published, blocks),
        }
    }

    fn keep_position(&mut self, call: &mut Call<'_>) {
        if !call.position_saved {
            call.position_saved = true;
            call.original_after = self.after.take();
        }
    }

    fn advance_past(&mut self, call: &mut Call<'_>, blocks: &RangeInclusive<u32>) {
        self.keep_position(call);
        self.advance(self.boundary(blocks));
    }

    fn pass(&mut self, call: &mut Call<'_>, blocks: &RangeInclusive<u32>) -> Turn {
        self.advance_past(call, blocks);
        Turn::Again
    }

    fn visit_generation(
        &mut self,
        call: &mut Call<'_>,
        changes: &[Arc<crate::changes::Changes>],
        blocks: RangeInclusive<u32>,
    ) -> Result<Turn, StoreError> {
        let after = self
            .after
            .as_ref()
            .map(|(block, key)| crate::generation::Resume { block: *block, key });
        let entry = self.entry();
        let held = self.retained() + call.cursor_bytes + call.rollback_bytes;
        let mut last = after;
        let mut versions: Vec<crate::file::Version<'_>> = Vec::new();
        let mut bytes: usize = 0;
        let visit = &mut call.visit;
        // Bound: each pass adds at least one version until the row or byte limit or end of input.
        while versions.len() < visit.rows.get()
            && bytes < crate::file::raw::paged::rows::BATCH_BYTES
        {
            let Some(((block, key), presented)) = crate::generation::lineage_storage(
                changes,
                entry,
                self.entry_prefix(),
                blocks.clone(),
                last.as_ref(),
                self.direction,
                (
                    visit.rows.get() - versions.len(),
                    crate::file::raw::paged::rows::BATCH_BYTES - bytes,
                ),
            ) else {
                break;
            };
            let mut presented = presented.peekable();
            // reason: a group's first row is presented whatever its size; past the first of the
            // delivery it waits for a delivery of its own.
            if !versions.is_empty()
                && presented.peek().is_some_and(|version| {
                    bytes + row_bytes(version) > crate::file::raw::paged::rows::BATCH_BYTES
                })
            {
                break;
            }
            let (slots, held_slots) = grown(&versions, presented.len())?;
            let required = held
                .checked_add(held_slots)
                .and_then(|total| total.checked_add(key.len()))
                .ok_or(StoreError::SizeOverflow)?;
            (call.output)(required)?;
            let Ok(()) = versions.try_reserve_exact(slots - versions.len()) else {
                return Err(StoreError::OutOfMemory);
            };
            for version in presented {
                bytes += row_bytes(&version);
                versions.push(version);
            }
            last = Some(crate::generation::Resume { block, key });
        }
        let Some(crate::generation::Resume { block, key }) = last.filter(|_| !versions.is_empty())
        else {
            return Ok(self.pass(call, &blocks));
        };
        let read = versions.len();
        visit.consumer.receive(&mut versions.into_iter().map(Ok), read)?;
        let key = Vec::from(key);
        self.keep_position(call);
        self.after = Some((block, key));
        Ok(Turn::Visited)
    }

    fn reserve_reads(&mut self, call: &Call<'_>, file: &crate::File) -> Result<(), StoreError> {
        if self.reads.iter().rev().any(|row| row.file == *file) {
            return Ok(());
        }
        let retained = self.retained() + call.rollback_bytes + call.cursor_bytes;
        crate::file::raw::room(&mut self.reads, |bytes| {
            call.reserve(retained.checked_add(bytes).ok_or(StoreError::SizeOverflow)?)
        })?;
        self.reads.push(FileReads { file: *file, bytes: 0, payloads: 0, metadata: 0, cached: 0 });
        Ok(())
    }

    fn read_file(
        &mut self,
        call: &mut Call<'_>,
        kind: &Kind,
        record: &crate::pin::Kept,
        blocks: RangeInclusive<u32>,
    ) -> Result<Turn, StoreError> {
        let file = record.record().file;
        self.file = None;
        self.reserve_reads(call, &file)?;
        let pin = record.held(&self.chain, kind);
        let (region, opening) = pin.region()?;
        if let Consumer::Count(count) = &mut call.visit.consumer
            && self.prefix.is_none()
            && self.exact_key().is_none()
            && self.after.is_none()
        {
            let descriptor = region.region().descriptor()?;
            if *blocks.start() <= descriptor.domain.first && *blocks.end() >= descriptor.domain.last
            {
                let _ = add_count(count, crate::file::raw::host_len(descriptor.counts.rows)?)?;
                self.record_reads(
                    &file,
                    &[opening.requested_bytes, opening.unit_decodes, 0, opening.cache_hits],
                );
                return Ok(self.pass(call, &blocks));
            }
        }
        let region_bytes = pin.region_bytes(&region)?;
        let prefix_bytes = self.prefix.as_ref().map(Vec::len).unwrap_or(0);
        let workspace = region_bytes.checked_add(prefix_bytes).ok_or(StoreError::SizeOverflow)?;
        let charge = file_workspace(call, workspace)?;
        call.reserve(
            self.retained() + size_of::<FileCursor<'_>>() + call.rollback_bytes + call.cursor_bytes,
        )?;
        let scanned = FilePosition { file, first: self.first, blocks };
        let cursor = FileOpen { scanned, workspace, charge };
        let pages = pin.owned().into_region(&region, opening, region_bytes)?;
        let cursor = self.open_cursor(pages, cursor)?;
        self.read_open(call, Box::new(cursor))
    }

    fn open_cursor<'file>(
        &self,
        pages: crate::file::raw::Pages<'file>,
        open: FileOpen,
    ) -> Result<FileCursor<'file>, StoreError> {
        let FileOpen { scanned, workspace, charge } = open;
        let mut rows = crate::file::raw::paged::rows::BlockRows::new(
            pages,
            scanned.blocks.clone(),
            self.prefix.clone(),
            self.row_direction(),
        );
        let pass_bytes = rows.pass_bytes()?;
        if let Some((block, key)) = &self.after {
            rows.seek_after(*block, key);
        }
        Ok(FileCursor {
            position: scanned,
            workspace,
            charge,
            pass_bytes,
            counted: [0; COUNTERS],
            rows,
        })
    }

    fn read_open(
        &mut self,
        call: &mut Call<'_>,
        mut cursor: Box<FileCursor<'static>>,
    ) -> Result<Turn, StoreError> {
        if !crate::import::same(call.admit.budget(), cursor.charge.budget()) {
            cursor.charge = file_workspace(call, cursor.workspace)?;
        }
        let result = self.read_page(call, &mut cursor);
        let in_source =
            cursor.position.first == self.first || cursor.position.blocks.contains(&self.first);
        let retained = !self.done && in_source;
        if matches!(result, Ok(Turn::Visited)) && retained {
            cursor.position.first = self.first;
            self.file = Some(cursor);
        }
        result
    }

    /// The key of an entry that holds one key, else none.
    fn exact_key(&self) -> Option<&[u8]> {
        match self.entry() {
            Entry::Main(Key::Short(key)) => Some(key.as_ref()),
            Entry::Main(Key::Prefix(_) | Key::ChildRoots)
            | Entry::Child(_)
            | Entry::Extrinsics
            | Entry::Index(_) => None,
        }
    }

    fn read_page(
        &mut self,
        call: &mut Call<'_>,
        cursor: &mut FileCursor<'_>,
    ) -> Result<Turn, StoreError> {
        let held =
            self.retained() + call.rollback_bytes + call.cursor_bytes + size_of::<FileCursor<'_>>();
        call.reserve(held + cursor.pass_bytes)?;
        let active = call.active;
        let output = call.output;
        match &mut call.visit.consumer {
            Consumer::Count(count) => {
                call.chronological_read = true;
                let checked = cursor.rows.count_storage(self.exact_key(), active);
                self.record_file_reads(cursor);
                let answered = add_count(count, checked?)? >= call.visit.rows.get();
                let passed = self.pass(call, &cursor.position.blocks);
                Ok(if answered { Turn::Visited } else { passed })
            }
            Consumer::Versions(receive) => {
                let next = cursor.rows.next_bytes(&|| active.is_some_and(|active| !active()));
                self.record_file_reads(cursor);
                crate::import::require_active(active)?;
                let blocks = &cursor.position.blocks;
                let Some(next) = next? else { return Ok(self.pass(call, blocks)) };
                let space = held + cursor.pass_bytes;
                output(next.checked_add(space).ok_or(StoreError::CountOverflow)?)?;
                call.chronological_read = true;
                cursor.rows.visit(call.visit.rows.get(), self.exact_key(), *receive)?;
                self.record_file_reads(cursor);
                if cursor.rows.is_exhausted() {
                    let _ = cursor.rows.take_scanned();
                    self.advance_past(call, &cursor.position.blocks);
                } else if let Some((block, key)) = cursor.rows.take_scanned() {
                    self.keep_position(call);
                    self.scanned(block, key);
                }
                Ok(Turn::Visited)
            }
        }
    }

    fn record_file_reads(&mut self, file: &mut FileCursor<'_>) {
        let reads = file.rows.reads();
        let counts = [reads.requested_bytes, reads.unit_decodes, 0, reads.cache_hits];
        let mut delta = [0; COUNTERS];
        // reason: each array has the same fixed number of counters.
        for ((value, before), difference) in counts.iter().zip(&file.counted).zip(&mut delta) {
            *difference = value.saturating_sub(*before);
        }
        self.record_reads(&file.position.file, &delta);
        file.counted = counts;
    }

    fn read_bodies(
        &mut self,
        call: &mut Call<'_>,
        published: &crate::store::Committed,
        blocks: RangeInclusive<u32>,
    ) -> Result<Turn, StoreError> {
        #[expect(
            clippy::disallowed_methods,
            reason = "without a committed head the body source has no blocks beyond genesis"
        )]
        let committed = published.published.committed.map_or(0, |head| head.number());
        // reason: the cursor keeps a copy of a body's four-byte key.
        let held = self.retained() + call.rollback_bytes + call.cursor_bytes + 4;
        let (output, visit) = (call.output, &mut call.visit);
        let walk = BodyWalk {
            blocks: blocks.clone(),
            committed,
            direction: self.direction,
            after: self.after.as_ref().map(|(block, _)| *block),
            rows: visit.rows,
        };
        let last = bodies_next(&published.read, walk, |versions, count, bytes| {
            let slots = count.checked_mul(size_of::<crate::file::Version<'_>>());
            let total = slots.and_then(|slots| slots.checked_add(bytes + held));
            output(total.ok_or(StoreError::SizeOverflow)?)?;
            visit.consumer.receive(versions, count)
        })?;
        let Some(last) = last else { return Ok(self.pass(call, &blocks)) };
        self.keep_position(call);
        self.after = Some((last, Vec::from(last.to_be_bytes())));
        Ok(Turn::Visited)
    }

    fn next_source<'published>(
        &self,
        published: &'published crate::store::Published,
    ) -> Option<(Source<'published>, RangeInclusive<u32>)> {
        let next = match &self.after {
            Some((block, _)) if self.direction == Direction::Reverse => (*block).min(self.first),
            Some((block, _)) => (*block).max(self.first),
            None => self.first,
        };
        select_source(
            &self.storage,
            &self.blocks,
            next,
            self.direction,
            &published.catalogue,
            &published.generations,
        )
    }

    const fn entry(&self) -> &Entry {
        let (Storage::Changes(entry) | Storage::Snapshot(entry)) = &self.storage;
        entry
    }
    fn entry_prefix(&self) -> &[u8] {
        if let Some(prefix) = &self.prefix {
            return prefix;
        }
        match self.entry() {
            Entry::Main(key) => key.bytes(),
            Entry::Child(_) | Entry::Extrinsics | Entry::Index(_) => &[],
        }
    }
    fn advance(&mut self, through: u32) {
        self.file = None;
        let next = match self.direction {
            Direction::Reverse => through.checked_sub(1),
            Direction::Forward => through.checked_add(1),
        };
        match next {
            Some(first) => {
                self.first = first;
                self.after = None;
            }
            None => self.done = true,
        }
    }
    fn scanned(&mut self, block: u32, key: Vec<u8>) {
        let direction = self.row_direction();
        if !key.starts_with(self.entry_prefix())
            && follows(&key[..], self.entry_prefix(), direction)
            || matches!(self.entry(), Entry::Main(Key::Short(short)) if follows(&key[..], short.as_ref(), direction))
        {
            self.advance(block);
        } else {
            self.after = Some((block, key));
        }
    }
}

fn row_bytes(version: &crate::file::Version<'_>) -> usize {
    let value = match &version.value {
        Some(value) => value.bytes.len(),
        None => 0,
    };
    version.key.len() + value
}

/// Charges a file reader's workspace beside the call's.
fn file_workspace(call: &mut Call<'_>, bytes: usize) -> Result<Charge, StoreError> {
    let mut charge = call.admit.split(0);
    crate::finality::admission(&mut charge, bytes)?;
    Ok(charge)
}

/// Where a body walk goes: its blocks and their committed end, its direction, the block it
/// resumes after and the most bodies it delivers.
struct BodyWalk {
    blocks: RangeInclusive<u32>,
    committed: u32,
    direction: Direction,
    after: Option<u32>,
    rows: NonZeroUsize,
}

/// The next open bodies after `after` in the walk's order, at most `rows` of them and past the
/// first within the delivery's bytes, passed to `receive` as versions with their count and bytes;
/// the last block passed, or none past the walk.
fn bodies_next<F: FnOnce(&mut Versions<'_>, usize, usize) -> Result<(), StoreError>>(
    read: &ReadTransaction,
    walk: BodyWalk,
    receive: F,
) -> Result<Option<u32>, StoreError> {
    let BodyWalk { blocks, committed, direction, after, rows } = walk;
    let blocks = match (after, direction) {
        (None, _) => blocks,
        (Some(block), Direction::Forward) => match block.checked_add(1) {
            Some(next) => next.max(*blocks.start())..=*blocks.end(),
            None => return Ok(None),
        },
        (Some(block), Direction::Reverse) => match block.checked_sub(1) {
            Some(next) => *blocks.start()..=next.min(*blocks.end()),
            None => return Ok(None),
        },
    };
    if blocks.is_empty() {
        return Ok(None);
    }
    let bodies = read.open_table(crate::block::BODIES)?;
    let mut held = Vec::new();
    let mut bytes: usize = 0;
    for row in ordered(crate::block::rows(read, blocks, committed)?, direction) {
        let full = held.len() >= rows.get();
        if full || bytes >= crate::file::raw::paged::rows::BATCH_BYTES {
            break;
        }
        let (key, row) = row?;
        let key = key.value();
        let Some(version) = crate::block::version(row.value().body) else {
            return Err(StoreError::MissingBody { block: key.number });
        };
        let Some(body) = bodies.get(key)? else { return Err(StoreError::MissingRecord) };
        if !held.is_empty()
            && bytes.saturating_add(body.value().len()) > crate::file::raw::paged::rows::BATCH_BYTES
        {
            break;
        }
        // reason: the cursor hands the open row on as a body file's row, whose readers refuse a
        // malformed body as a malformed source; the open row's damage is the store's.
        for extrinsic in crate::block::extrinsics(body.value(), crate::block::damaged)? {
            let _ = extrinsic?;
        }
        bytes = bytes.saturating_add(body.value().len());
        held.push((key.number.to_be_bytes(), version, body));
    }
    let Some((last, _, _)) = held.last() else { return Ok(None) };
    let last = u32::from_be_bytes(*last);
    let mut versions = held.iter().map(|(key, version, body)| {
        Ok(crate::file::Version::body(key, u32::from_be_bytes(*key), *version, body.value()))
    });
    receive(&mut versions, held.len(), bytes)?;
    Ok(Some(last))
}

struct Candidate<'published> {
    start: u32,
    end: u32,
    source: Source<'published>,
}

impl Candidate<'_> {
    const fn is_closed(&self) -> bool {
        matches!(self.source, Source::File { kind: _, record: _ })
    }
}

struct Walk<'blocks> {
    blocks: &'blocks RangeInclusive<u32>,
    next: u32,
    direction: Direction,
}

impl Walk<'_> {
    fn consider_files<'published>(
        &self,
        selected: &mut Option<Candidate<'published>>,
        catalogue: &'published crate::store::Catalogue,
        kinds: [Option<&Kind>; 2],
    ) {
        let range = match self.direction {
            Direction::Forward => (*self.blocks.start()).max(self.next)..=*self.blocks.end(),
            Direction::Reverse => *self.blocks.start()..=(*self.blocks.end()).min(self.next),
        };
        for kind in kinds.into_iter().flatten() {
            let Some(record) = catalogue.source(kind, &range, self.direction) else { continue };
            let blocks = record.record().range.blocks();
            self.consider(
                selected,
                Candidate {
                    start: *blocks.start(),
                    end: *blocks.end(),
                    source: Source::File { kind: kind.clone(), record },
                },
            );
        }
    }

    fn consider<'published>(
        &self,
        selected: &mut Option<Candidate<'published>>,
        mut candidate: Candidate<'published>,
    ) {
        let reverse = self.direction == Direction::Reverse;
        candidate.start =
            candidate.start.max(*self.blocks.start()).max(if reverse { 0 } else { self.next });
        candidate.end =
            candidate.end.min(*self.blocks.end()).min(if reverse { self.next } else { u32::MAX });
        if candidate.start <= candidate.end
            && selected.as_ref().is_none_or(|held| self.precedes(&candidate, held))
        {
            *selected = Some(candidate);
        }
    }

    fn precedes(&self, candidate: &Candidate<'_>, held: &Candidate<'_>) -> bool {
        if self.direction == Direction::Reverse {
            (candidate.end, candidate.is_closed()) > (held.end, held.is_closed())
        } else {
            (candidate.start, !candidate.is_closed()) < (held.start, !held.is_closed())
        }
    }
}

/// Selects the next body chunk from the identities the block capture owns.
pub(crate) fn body_source<'capture>(
    blocks: &RangeInclusive<u32>,
    next: u32,
    direction: Direction,
    catalogue: &'capture crate::store::Catalogue,
) -> Option<(Source<'capture>, RangeInclusive<u32>)> {
    select_source(&Storage::Changes(Entry::Extrinsics), blocks, next, direction, catalogue, &[])
}

fn select_source<'published>(
    storage: &Storage,
    blocks: &RangeInclusive<u32>,
    next: u32,
    direction: Direction,
    catalogue: &'published crate::store::Catalogue,
    generations: &[crate::store::LiveGeneration],
) -> Option<(Source<'published>, RangeInclusive<u32>)> {
    let (Storage::Changes(entry) | Storage::Snapshot(entry)) = storage;
    let wanted = Kind::Storage(storage.clone());
    if matches!(storage, Storage::Snapshot(_)) {
        let point = *blocks.start();
        return Some((
            match catalogue.get(&(wanted.clone(), point)) {
                Some(record) => Source::File { kind: wanted, record },
                None => Source::Missing,
            },
            point..=point,
        ));
    }
    let snapshot = if matches!(entry, Entry::Extrinsics) {
        Some(Kind::Storage(Storage::Snapshot(Entry::Extrinsics)))
    } else {
        None
    };
    let kinds = [Some(&wanted), snapshot.as_ref()];
    let walk = Walk { blocks, next, direction };
    let mut selected = None;
    walk.consider_files(&mut selected, catalogue, kinds);
    let closed = selected.as_ref().map(|file| (file.start, file.end));
    if matches!(entry, Entry::Extrinsics) {
        walk.consider(
            &mut selected,
            Candidate { start: *blocks.start(), end: *blocks.end(), source: Source::Bodies },
        );
    } else if !matches!(entry, Entry::Index(_)) {
        for crate::store::LiveGeneration { ordinal: _, blocks: range, generation } in generations {
            walk.consider(
                &mut selected,
                Candidate {
                    start: *range.start(),
                    end: *range.end(),
                    source: Source::Generation(Arc::clone(generation)),
                },
            );
        }
    }
    let candidate = selected?;
    let is_closed = candidate.is_closed();
    let Candidate { mut start, mut end, source } = candidate;
    // A closed range wins over open writes and over a later-starting overlapping file.
    if !is_closed {
        if let Some((closed_start, closed_end)) = closed {
            if direction == Direction::Reverse {
                start = start.max(closed_end.saturating_add(1));
            } else {
                end = end.min(closed_start.saturating_sub(1));
            }
        }
    } else if direction == Direction::Reverse
        && let Source::File { kind: source_kind, record } = &source
        && let Some(before) = record.record().range.blocks().start().checked_sub(1)
        && let Some(earlier) = catalogue.last_block(source_kind, before)
    {
        start = start.max(earlier.saturating_add(1));
    }
    Some((source, start..=end))
}

#[cfg(test)]
mod tests {
    use core::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;

    use shukuzo_core::merkle::{Entry, StorageBytes};
    use shukuzo_test_utils::random::SplitMix64;

    use crate::file::{Kind, Storage};
    use crate::import::cursor::{Direction, Rows, Source};

    #[test]
    fn source_selection_matches_only_requested_entry() {
        let directory = shukuzo_test_utils::directory::scratch();
        let store = crate::store::tests::open(
            directory.path(),
            &[shukuzo_test_support::spec::small_genesis()],
        );
        let mut input = Vec::new();
        for index in 0_u32..1024 {
            input.push(
                crate::close::tests::change(
                    crate::generation::KeyRef::Storage {
                        child: Some(&index.to_be_bytes()),
                        key: b"wanted",
                    },
                    1,
                    Some(StorageBytes::inline(b"unrelated")),
                )
                .unwrap(),
            );
        }
        let mut expected = Vec::new();
        for number in [1, 64] {
            input.push(
                crate::close::tests::change(
                    crate::generation::KeyRef::Storage { child: None, key: b"wanted" },
                    number,
                    Some(StorageBytes::inline(b"selected")),
                )
                .unwrap(),
            );
            expected.push(
                crate::file::raw::storage(
                    b"wanted",
                    number,
                    Some(StorageBytes::inline(b"selected")),
                    crate::file::READ_BYTES,
                )
                .unwrap(),
            );
        }
        crate::close::tests::segment_rows(&store, input).unwrap();
        for direction in [Direction::Forward, Direction::Reverse] {
            let mut rows = Rows::try_new(
                store.core().published.load_full(),
                &store.chain().genesis_hash(),
                Storage::Changes(Entry::Main(Entry::of(b"wanted").into_owned())),
                1..=64,
                crate::store::Hold::Work(store.core().lease(*(1..=64).start())),
            )
            .unwrap();
            rows.select_reverse(direction).unwrap();
            let mut found = Vec::new();
            while let Some(page) = rows
                .read_with(&mut shukuzo_core::memory::Charge::default(), &|_| Ok(()), None)
                .unwrap()
            {
                found.extend(page);
            }
            if direction == Direction::Reverse {
                expected.reverse();
            }
            assert_eq!(found, expected);
        }
    }

    #[test]
    fn source_selection_preserves_closed_cutovers_and_priority() {
        let directory = shukuzo_test_utils::directory::scratch();
        let store = crate::store::tests::open(
            directory.path(),
            &[shukuzo_test_support::spec::small_genesis()],
        );
        let file = crate::File::import(&mut &b"unopened source"[..]).unwrap();
        for entry in [Entry::Main(Entry::of(b"wanted").into_owned()), Entry::Extrinsics] {
            let body = matches!(entry, Entry::Extrinsics);
            let storage = Storage::Changes(entry);
            let wanted = Kind::Storage(storage.clone());
            let mut catalogue = store.core().facts();
            for (kind, from, to) in [(wanted.clone(), 17, 32), (wanted.clone(), 33, 48)] {
                catalogue
                    .insert(
                        store.core(),
                        &(kind, from),
                        &crate::file::Record {
                            file,
                            range: crate::file::Range::Changes(from..=to),
                            crc: 0,
                            writes: crate::file::LogicalWrites::default(),
                        },
                    )
                    .unwrap();
            }
            let mut rows = Rows::try_new(
                store.core().published.load_full(),
                &store.chain().genesis_hash(),
                storage,
                1..=64,
                crate::store::Hold::Work(store.core().lease(*(1..=64).start())),
            )
            .unwrap();
            for direction in [Direction::Forward, Direction::Reverse] {
                let reverse = direction == Direction::Reverse;
                rows.select_reverse(direction).unwrap();
                for (from, to, closed) in crate::import::cursor::ordered(
                    [(1, 16, false), (17, 32, true), (33, 48, true), (49, 64, false)].into_iter(),
                    direction,
                ) {
                    rows.first = if reverse { to } else { from };
                    // reason: storage rows outside the closed ranges have no source, so
                    // selection moves to the next closed range in the scan's direction.
                    let expected =
                        if closed || body {
                            Some(from..=to)
                        } else {
                            crate::import::cursor::ordered(
                                [17..=32, 33..=48].into_iter(),
                                direction,
                            )
                            .find(|closed| {
                                if reverse { closed.end() < &from } else { closed.start() > &to }
                            })
                        };
                    let Some((source, blocks)) = rows.next_source(&catalogue) else {
                        assert_eq!(expected, None, "{from}..={to}");
                        continue;
                    };
                    assert_eq!(Some(blocks), expected);
                    if body && !closed {
                        assert!(matches!(source, Source::Bodies));
                    } else {
                        assert!(
                            matches!(source, Source::File { kind, record: _ } if kind == wanted)
                        );
                    }
                }
                rows.first = rows.initial();
            }
            if body {
                catalogue.remove(&(wanted, 33));
                let snapshot = Kind::Storage(Storage::Snapshot(Entry::Extrinsics));
                catalogue
                    .insert(
                        store.core(),
                        &(snapshot.clone(), 48),
                        &crate::file::Record {
                            file,
                            range: crate::file::Range::Snapshot(48),
                            crc: 0,
                            writes: crate::file::LogicalWrites::default(),
                        },
                    )
                    .unwrap();
                rows.first = 48;
                assert!(
                    matches!(rows.next_source(&catalogue).unwrap().0, Source::File { kind, record } if kind == snapshot && *record.record().range.blocks().start() == 48)
                );
            }
        }
    }

    #[test]
    fn cancellation_after_forward_and_reverse_delivery_preserves_position() {
        let directory = shukuzo_test_utils::directory::scratch();
        let store = crate::store::tests::open(
            directory.path(),
            &[shukuzo_test_support::spec::small_genesis()],
        );
        let generation = crate::generation::Generation::new(Arc::new(event_listener::Event::new()));
        generation
            .append(&(1..=3).map(crate::generation::tests::changes).collect::<Vec<_>>())
            .unwrap();
        let mut catalogue = store.core().facts();
        catalogue.generations =
            Arc::new(vec![crate::store::LiveGeneration { ordinal: 1, blocks: 1..=3, generation }]);
        store.core().install(store.core().opened(catalogue).unwrap());
        let permit = |_: usize| Ok(());
        for direction in [Direction::Forward, Direction::Reverse] {
            let reverse = direction == Direction::Reverse;
            let mut rows = Rows::try_new(
                store.core().published.load_full(),
                &store.chain().genesis_hash(),
                Storage::Changes(Entry::Main(Entry::of(b"a").into_owned())),
                1..=3,
                crate::store::Hold::Work(store.core().lease(*(1..=3).start())),
            )
            .unwrap();
            rows.select_reverse(direction).unwrap();
            let first = rows
                .read_with(&mut shukuzo_core::memory::Charge::default(), &permit, None)
                .unwrap()
                .unwrap();
            let previous = rows.after.clone();
            let calls = AtomicUsize::new(0);
            let active = || calls.fetch_add(1, Ordering::Relaxed) == 0;
            assert_eq!(
                rows.read_with(
                    &mut shukuzo_core::memory::Charge::default(),
                    &permit,
                    Some(&active)
                )
                .unwrap_err()
                .kind(),
                crate::ErrorKind::Request
            );
            assert_eq!(rows.after, previous);
            let second = rows
                .read_with(&mut shukuzo_core::memory::Charge::default(), &permit, None)
                .unwrap()
                .unwrap();
            assert_eq!((first[0].block, second[0].block), if reverse { (3, 2) } else { (1, 2) });
        }
    }

    /// A snapshot read at a point whose snapshot the catalogue lacks is refused.
    #[test]
    fn a_snapshot_cursor_refuses_a_point_the_catalogue_lacks() {
        let directory = shukuzo_test_utils::directory::scratch();
        let store = crate::store::tests::open(
            directory.path(),
            &[shukuzo_test_support::spec::small_genesis()],
        );
        let storage = Storage::Snapshot(Entry::Main(Entry::of(b"a").into_owned()));
        let kind = Kind::Storage(storage.clone());
        let published = store.core().published.load_full();
        assert!(published.published.catalogue.get(&(kind, 1)).is_none());
        let mut rows = Rows::try_new(
            published,
            &store.chain().genesis_hash(),
            storage,
            1..=1,
            crate::store::Hold::Work(store.core().lease(1)),
        )
        .unwrap();
        let permit = |_: usize| Ok(());
        let error = rows
            .read_with(&mut shukuzo_core::memory::Charge::default(), &permit, None)
            .unwrap_err();
        assert!(matches!(error, crate::StoreError::MissingHistory { block: 1 }), "{error:?}");
    }

    #[test]
    fn unreadable_source_preserves_cursor_position() {
        let directory = shukuzo_test_utils::directory::scratch();
        let store = crate::store::tests::open(
            directory.path(),
            &[shukuzo_test_support::spec::small_genesis()],
        );
        let storage = Storage::Changes(Entry::Main(Entry::of(b"key").into_owned()));
        let kind = Kind::Storage(storage.clone());
        let file = crate::File::import(&mut &b"unopened cursor source"[..]).unwrap();
        let mut published = store.core().facts();
        published
            .insert(
                store.core(),
                &(kind, 1),
                &crate::file::Record {
                    file,
                    range: crate::file::Range::Changes(1..=2),
                    crc: 0,
                    writes: crate::file::LogicalWrites::default(),
                },
            )
            .unwrap();
        store.core().install(store.core().opened(published).unwrap());
        let mut rows = Rows::try_new(
            store.core().published.load_full(),
            &store.chain().genesis_hash(),
            storage,
            1..=2,
            crate::store::Hold::Work(store.core().lease(*(1..=2).start())),
        )
        .unwrap();

        let output_calls = AtomicUsize::new(0);
        let permit_output = |_: usize| {
            let _ = output_calls.fetch_add(1, Ordering::Relaxed);
            Ok(())
        };
        let error = rows
            .read_with(&mut shukuzo_core::memory::Charge::default(), &permit_output, None)
            .unwrap_err();
        assert_eq!(error.kind(), crate::ErrorKind::Damaged);
        assert_eq!(output_calls.load(Ordering::Relaxed), 1);
        assert_eq!(
            rows.reads,
            [crate::import::cursor::FileReads {
                file,
                bytes: 0,
                payloads: 0,
                metadata: 0,
                cached: 0
            }]
        );
        assert_eq!(rows.first, 1);
        assert!(rows.after.is_none());
        assert!(!rows.done);
        assert!(!store.core().shared.directory.join(file.name()).exists());

        let count = rows.count_storage(
            &mut shukuzo_core::memory::Charge::default(),
            &permit_output,
            None,
            core::num::NonZeroUsize::MIN,
        );
        assert_eq!(count.unwrap_err().kind(), crate::ErrorKind::Damaged);
        assert_eq!(rows.first, 1);
        assert!(rows.after.is_none());
    }

    #[test]
    fn admission_failure_keeps_position_after_an_empty_source() {
        let directory = shukuzo_test_utils::directory::scratch();
        let store = crate::store::tests::open(
            directory.path(),
            &[shukuzo_test_support::spec::small_genesis()],
        );
        let mut published = store.core().facts();
        let rows = [1, 2].into_iter().map(|number| {
            let generation =
                crate::generation::Generation::new(Arc::new(event_listener::Event::new()));
            generation
                .append(&[Arc::new(
                    crate::changes::Changes::try_new(
                        number,
                        sp_storage::StateVersion::V1,
                        if number == 2 { vec![(b"a".to_vec(), Some(vec![9]))] } else { Vec::new() },
                        Vec::new(),
                        &[],
                    )
                    .unwrap(),
                )])
                .unwrap();
            crate::store::LiveGeneration { ordinal: number, blocks: number..=number, generation }
        });
        published.generations = Arc::new(rows.collect());
        store.core().install(store.core().opened(published).unwrap());
        let mut rows = Rows::try_new(
            store.core().published.load_full(),
            &store.chain().genesis_hash(),
            Storage::Changes(Entry::Main(Entry::of(b"a").into_owned())),
            1..=2,
            crate::store::Hold::Work(store.core().lease(*(1..=2).start())),
        )
        .unwrap();

        let refuse = |_: usize| Err(crate::StoreError::InsufficientMemory);
        assert_eq!(
            rows.read_with(&mut shukuzo_core::memory::Charge::default(), &refuse, None)
                .unwrap_err()
                .kind(),
            crate::ErrorKind::Exhausted
        );
        assert_eq!(rows.first, 1);
        assert!(rows.after.is_none());
        assert!(!rows.done);
        let admit = |_: usize| Ok(());
        let page = rows
            .read_with(&mut shukuzo_core::memory::Charge::default(), &admit, None)
            .unwrap()
            .unwrap();
        assert_eq!(page.len(), 1);
        assert_eq!((page[0].block, page[0].key()), (2, b"a".as_slice()));
        assert!(
            rows.read_with(&mut shukuzo_core::memory::Charge::default(), &admit, None)
                .unwrap()
                .is_none()
        );
    }

    #[test]
    fn captured_file_delivers_multirow_batches_in_both_directions() {
        let directory = shukuzo_test_utils::directory::scratch();
        let store = crate::store::tests::open_with_blocks_per_file(
            directory.path(),
            &[shukuzo_test_support::spec::small_genesis()],
            128,
        );
        let key = [23_u8; 32];
        let values = 1..=64_u32;
        let native = values
            .clone()
            .map(|block| {
                crate::close::tests::change(
                    crate::generation::KeyRef::Storage { child: None, key: &key },
                    block,
                    Some(StorageBytes::inline(&block.to_le_bytes())),
                )
                .unwrap()
            })
            .collect();
        crate::close::tests::segment_rows(&store, native).unwrap();
        let publication = store.core().published.load_full();
        let storage = Storage::Changes(Entry::Main(Entry::of(&key).into_owned()));
        for direction in [Direction::Forward, Direction::Reverse] {
            let mut rows = Rows::try_new(
                Arc::clone(&publication),
                &store.chain().genesis_hash(),
                storage.clone(),
                values.clone(),
                crate::store::Hold::Captured(1),
            )
            .unwrap();
            rows.select_reverse(direction).unwrap();
            let target = core::num::NonZeroUsize::new(16).unwrap();
            let limit = 64 << 20;
            let budget = Arc::new(shukuzo_core::memory::Budget::try_new(limit).unwrap());
            let mut workspace = budget.charge(0).unwrap();
            let first = rows.copied(&mut workspace, &|_| Ok(()), None, target).unwrap().unwrap();
            assert!(first.len() > 1 && first.len() < 64);
            assert!(budget.remaining() < limit);
            let mut found: Vec<_> = first.into_iter().map(|row| row.block).collect();
            while let Some(page) = rows.copied(&mut workspace, &|_| Ok(()), None, target).unwrap() {
                found.extend(page.into_iter().map(|row| row.block));
            }
            assert_eq!(
                found,
                crate::import::cursor::ordered(values.clone(), direction).collect::<Vec<_>>()
            );
            assert_eq!(budget.remaining(), limit);

            let clipped = 3..=62;
            let mut counter = Rows::try_new(
                Arc::clone(&publication),
                &store.chain().genesis_hash(),
                storage.clone(),
                clipped.clone(),
                crate::store::Hold::Captured(1),
            )
            .unwrap();
            counter.select_reverse(direction).unwrap();
            checked_count(&mut counter, clipped.count(), &mut workspace, &budget, target);
        }
    }

    const MAX_BUDGET_BYTES: usize = 64 * 1024 * 1024;
    /// The file reader's charge holds its workspace. What the call reserves beside it is the pass,
    /// the cursor, the next row the visit admits and its copy. A resumed reader's pass holds no
    /// workspace either.
    #[test]
    fn a_file_readers_workspace_is_charged_once() {
        let key = [23_u8; 32];
        let (_directory, store, storage) = closed_changes(&key, &small_values());
        let mut rows = captured(&store, &storage, 64);
        let kind = Kind::Storage(storage);
        let publication = store.core().published.load_full();
        let catalogue = &publication.published.catalogue;
        let (_, kept) = catalogue.iter().find(|((held, _), _)| *held == kind).unwrap();
        let pin = kept.held(&store.chain().genesis_hash(), &kind);
        let reader = pin.sized().unwrap().row_required().unwrap();
        let budget = Arc::new(shukuzo_core::memory::Budget::try_new(MAX_BUDGET_BYTES).unwrap());
        let mut workspace = budget.charge(0).unwrap();
        let largest = parking_lot::Mutex::new(0_usize);
        let output = |bytes: usize| {
            let mut largest = largest.lock();
            *largest = bytes.max(*largest);
            Ok(())
        };
        let page = rows.read_with(&mut workspace, &output, None).unwrap().unwrap();
        let Some(file) = &rows.file else {
            panic!("a captured file stays open between reads");
        };
        let pass = file.rows.block_scan_bytes().unwrap() - reader;
        assert!(file.workspace >= reader, "{reader} of {}", file.workspace);
        assert_eq!(MAX_BUDGET_BYTES - budget.remaining(), file.workspace);
        let copied: usize = page.iter().map(crate::file::raw::Row::capacity).sum();
        let cursor = size_of::<crate::import::cursor::FileCursor<'_>>()
            + rows.reads.capacity() * size_of::<crate::import::cursor::FileReads>()
            + 2 * key.len();
        let beside = size_of_val(page.as_slice()) + copied + cursor;
        assert!(reader > beside, "a second {reader} would not show beside {beside}");
        // reason: the visit reserves its next row and slot before the copy reserves them again.
        let next = page[0].capacity() + size_of::<crate::file::raw::Row>();
        assert!(*largest.lock() <= pass + beside + next, "{} beside {reader}", *largest.lock());
    }

    /// The reader and what the call reserves draw on one account, as in a query's pool. One byte
    /// under the reader and its pass, the read is refused, keeps its position and holds only its
    /// read counters. The whole of it is enough.
    #[test]
    fn a_read_without_room_for_its_pass_holds_nothing() {
        let (_directory, store, kind) = closed_changes(&[29_u8; 32], &small_values());
        let (first, totals, _) = read_within(&mut captured(&store, &kind, 64), 64 << 20);
        assert_eq!(first.unwrap(), 1);
        // The pass is reserved, then the row beside it.
        let &[.., pass, whole] = totals.as_slice() else { panic!("{totals:?}") };
        assert!(pass < whole, "{totals:?}");
        let mut rows = captured(&store, &kind, 64);
        let (refused, _, held) = read_within(&mut rows, pass - 1);
        assert_eq!(refused.unwrap_err().kind(), crate::ErrorKind::Exhausted);
        assert_eq!(held, rows.reads.capacity() * size_of::<crate::import::cursor::FileReads>());
        assert!(rows.file.is_none() && rows.after.is_none());
        assert_eq!(read_within(&mut rows, whole).0.unwrap(), 1);
    }

    /// The first block of one read whose reader and output share `limit` bytes, the bytes held
    /// after each of its reservations, and those it holds once its rows drop.
    fn read_within(
        rows: &mut Rows,
        limit: usize,
    ) -> (Result<u32, crate::StoreError>, Vec<usize>, usize) {
        let budget = Arc::new(shukuzo_core::memory::Budget::try_new(limit).unwrap());
        let mut workspace = budget.charge(0).unwrap();
        let output = parking_lot::Mutex::new(budget.charge(0).unwrap());
        let totals = parking_lot::Mutex::new(Vec::new());
        let page = rows.read_with(
            &mut workspace,
            &|bytes| {
                output.lock().resize(bytes)?;
                totals.lock().push(limit - budget.remaining());
                Ok(())
            },
            None,
        );
        let first = page.map(|page| page.unwrap().first().unwrap().block);
        let position = rows.after.as_ref().map(|(_, key)| key.capacity()).unwrap_or(0);
        output.lock().resize(rows.retained() + position).unwrap();
        (first, totals.into_inner(), limit - budget.remaining())
    }

    /// The little-endian block number of each of 64 blocks.
    fn small_values() -> Vec<Vec<u8>> {
        (1..=64_u32).map(|block| Vec::from(block.to_le_bytes())).collect()
    }

    /// A store with one closed file in which each block from 1 writes the next of `values` to
    /// `key`, and the kind of those changes.
    fn closed_changes(
        key: &[u8; 32],
        values: &[Vec<u8>],
    ) -> (shukuzo_test_utils::directory::Scratch, Arc<crate::Store>, Storage) {
        let directory = shukuzo_test_utils::directory::scratch();
        let store = crate::store::tests::open_with_blocks_per_file(
            directory.path(),
            &[shukuzo_test_support::spec::small_genesis()],
            128,
        );
        // reason: the blocks have no end, so every value has one.
        let native = (1..)
            .zip(values)
            .map(|(block, value)| {
                crate::close::tests::change(
                    crate::generation::KeyRef::Storage { child: None, key },
                    block,
                    Some(StorageBytes::inline(value)),
                )
                .unwrap()
            })
            .collect();
        crate::close::tests::segment_rows(&store, native).unwrap();
        let storage = Storage::Changes(Entry::Main(Entry::of(key).into_owned()));
        (directory, store, storage)
    }

    /// A cursor over the changes of blocks 1 to `last`, through the current publication.
    fn captured(store: &Arc<crate::Store>, storage: &Storage, last: u32) -> Rows {
        Rows::try_new(
            store.core().published.load_full(),
            &store.chain().genesis_hash(),
            storage.clone(),
            1..=last,
            crate::store::Hold::Captured(1),
        )
        .unwrap()
    }

    /// As many rows as the limit are one delivery.
    #[test]
    fn a_delivery_at_its_rows_takes_them_all() {
        let deliveries = |count: usize, wanted: usize| {
            let (_directory, store, kind) = closed_changes(&[37_u8; 32], &vec![vec![7_u8]; count]);
            let mut rows = captured(&store, &kind, u32::try_from(count).unwrap());
            let budget = Arc::new(shukuzo_core::memory::Budget::try_new(64 << 20).unwrap());
            let mut workspace = budget.charge(0).unwrap();
            let wanted = core::num::NonZeroUsize::new(wanted).unwrap();
            let mut lengths = Vec::new();
            // Bound: each delivery consumes rows from the one changes file.
            while let Some(page) = rows.copied(&mut workspace, &|_| Ok(()), None, wanted).unwrap() {
                lengths.push(page.len());
            }
            assert_eq!(rows.counters().len(), 1, "the changes lie in one file");
            lengths
        };

        assert_eq!(deliveries(100, 100), [100]);
        assert_eq!(deliveries(101, 100), [100, 1]);
    }

    /// The bytes of each of two rows of one 32-byte key whose payloads, beside the key a pass
    /// holds once after its 4-byte length, come to the pass's limit.
    const FILLING_ROW: usize = (crate::file::raw::paged::rows::BATCH_BYTES + 32 - 4) / 2;

    /// Two rows whose key and payloads come to the pass's limit fill a delivery.
    #[test]
    fn a_delivery_at_its_bytes_takes_no_more() {
        let first_delivery = |bytes: usize| {
            let key = [31_u8; 32];
            let sample = vec![0_u8; bytes];
            let stored = StorageBytes::inline(sample.as_slice());
            let framed = crate::file::raw::storage_bytes(&key, Some(&stored)).unwrap();
            let value = vec![0_u8; bytes - (framed - bytes)];
            let (_directory, store, kind) = closed_changes(&key, &vec![value; 4]);
            let budget = Arc::new(shukuzo_core::memory::Budget::try_new(64 << 20).unwrap());
            let wanted = core::num::NonZeroUsize::new(4).unwrap();
            let page = captured(&store, &kind, 4)
                .copied(&mut budget.charge(0).unwrap(), &|_| Ok(()), None, wanted)
                .unwrap()
                .unwrap();
            assert!(page.iter().all(|row| crate::file::raw::Row::bytes(row) == bytes));
            page.len()
        };

        assert_eq!(first_delivery(FILLING_ROW), 2);
        assert_eq!(first_delivery(FILLING_ROW + 1), 1);
    }

    /// A delivery joins open bodies across blocks. It ends at its rows or past the last. A
    /// refused copy refuses the delivery, whose position stays.
    #[test]
    fn a_delivery_joins_open_bodies_across_blocks() {
        let first = 4 * crate::limits::SEGMENT_BLOCKS;
        let mut history = crate::store::drain::tests::History::new(first, Vec::new());
        let blocks = first..=first + 7;
        for _ in blocks.clone() {
            let _ = history.commit(Vec::new(), Vec::new());
        }
        let store = &history.store;
        let publication = store.core().published.load_full();
        for direction in [Direction::Forward, Direction::Reverse] {
            let expected: Vec<u32> =
                crate::import::cursor::ordered(blocks.clone(), direction).collect();
            let mut rows = Rows::try_new(
                Arc::clone(&publication),
                &store.chain().genesis_hash(),
                Storage::Changes(Entry::Extrinsics),
                blocks.clone(),
                crate::store::Hold::Captured(1),
            )
            .unwrap();
            rows.select_reverse(direction).unwrap();
            let mut workspace = shukuzo_core::memory::Charge::default();
            let mut read = |limit: usize, admitted: usize| {
                let calls = parking_lot::Mutex::new(0_usize);
                let output = |_: usize| {
                    let mut calls = calls.lock();
                    *calls += 1;
                    if *calls > admitted {
                        return Err(crate::StoreError::InsufficientMemory);
                    }
                    Ok(())
                };
                let limit = core::num::NonZeroUsize::new(limit).unwrap();
                let page = rows.copied(&mut workspace, &output, None, limit)?;
                Ok::<_, crate::StoreError>(
                    page.map(|page| page.iter().map(|row| row.block).collect::<Vec<u32>>()),
                )
            };
            assert_eq!(read(1, usize::MAX).unwrap().unwrap(), expected[..1]);
            assert_eq!(read(3, usize::MAX).unwrap().unwrap(), expected[1..4]);
            let refused = read(crate::file::raw::paged::ROWS, 1).unwrap_err();
            assert_eq!(refused.kind(), crate::ErrorKind::Exhausted);
            let rest = read(crate::file::raw::paged::ROWS, usize::MAX).unwrap().unwrap();
            assert_eq!(rest, expected[4..]);
            assert!(read(1, usize::MAX).unwrap().is_none());
        }
    }

    #[test]
    fn oversized_open_body_is_delivered_alone() {
        let first = 4 * crate::limits::SEGMENT_BLOCKS;
        let mut history = crate::store::drain::tests::History::new(first, Vec::new());
        let _ = history.commit(Vec::new(), Vec::new());
        let large_header = history.commit(Vec::new(), Vec::new());
        let large = parity_scale_codec::Encode::encode(&vec![vec![
            0_u8;
            crate::file::raw::paged::rows::BATCH_BYTES
        ]]);
        {
            let write = history.store.core().db.begin_write().unwrap();
            let key = crate::block::Key { number: first + 1, hash: large_header.hash().0 };
            let _ = write
                .open_table(crate::block::BODIES)
                .unwrap()
                .insert(key, large.as_slice())
                .unwrap();
            write.commit().unwrap();
        }
        let store = &history.store;
        let published = Arc::new(store.core().opened(store.core().facts()).unwrap());
        let mut rows = Rows::try_new(
            published,
            &store.chain().genesis_hash(),
            Storage::Changes(Entry::Extrinsics),
            first..=first + 1,
            crate::store::Hold::Captured(1),
        )
        .unwrap();
        let limit = core::num::NonZeroUsize::new(8).unwrap();
        let mut workspace = shukuzo_core::memory::Charge::default();
        let first_page = rows.copied(&mut workspace, &|_| Ok(()), None, limit).unwrap().unwrap();
        let second_page = rows.copied(&mut workspace, &|_| Ok(()), None, limit).unwrap().unwrap();
        assert_eq!(first_page.iter().map(|row| row.block).collect::<Vec<_>>(), [first]);
        assert_eq!(second_page.iter().map(|row| row.block).collect::<Vec<_>>(), [first + 1]);
        assert!(rows.copied(&mut workspace, &|_| Ok(()), None, limit).unwrap().is_none());
    }

    fn checked_count(
        counter: &mut Rows,
        expected: usize,
        workspace: &mut shukuzo_core::memory::Charge,
        budget: &shukuzo_core::memory::Budget,
        bound: core::num::NonZeroUsize,
    ) {
        let initial = budget.remaining();
        let boundary = counter.first;
        let refused = counter.count_storage(
            workspace,
            &|_| Err(crate::StoreError::InsufficientMemory),
            None,
            bound,
        );
        assert_eq!(refused.unwrap_err().kind(), crate::ErrorKind::Exhausted);
        assert_eq!(counter.first, boundary);
        assert_eq!(budget.remaining(), initial);

        let calls = parking_lot::Mutex::new(0_usize);
        let active = || {
            let mut called = calls.lock();
            *called += 1;
            *called < 2
        };
        let cancelled = counter.count_storage(workspace, &|_| Ok(()), Some(&active), bound);
        assert!(matches!(cancelled, Err(crate::StoreError::QueryClosed)));
        assert_eq!(counter.first, boundary);
        assert_eq!(budget.remaining(), initial);
        assert_eq!(
            counter.count_storage(workspace, &|_| Ok(()), None, bound).unwrap(),
            Some(expected),
        );
        assert_eq!(counter.count_storage(workspace, &|_| Ok(()), None, bound).unwrap(), None);
        assert_eq!(budget.remaining(), initial);
    }

    #[test]
    fn stateless_position_resumes_across_pages_and_drops_views_between_pages() {
        let directory = shukuzo_test_utils::directory::scratch();
        let store = crate::store::tests::open(
            directory.path(),
            &[shukuzo_test_support::spec::small_genesis()],
        );
        let prefix = [83_u8; 32];
        let storage = Storage::Changes(Entry::Main(Entry::of(&prefix).into_owned()));
        let mut changes = Vec::new();
        let mut expected = Vec::new();
        for block in 1_u32..=24 {
            for slot in 0_u32..3 {
                let mut key = Vec::from(prefix);
                key.extend_from_slice(&block.to_be_bytes());
                key.extend_from_slice(&slot.to_be_bytes());
                let value = [block as u8, slot as u8];
                changes.push(
                    crate::close::tests::change(
                        crate::generation::KeyRef::Storage { child: None, key: &key },
                        block,
                        Some(StorageBytes::inline(&value)),
                    )
                    .unwrap(),
                );
                expected.push((block, key, value.to_vec()));
            }
        }
        crate::close::tests::segment_rows(&store, changes).unwrap();
        let target = core::num::NonZeroUsize::new(5).unwrap();
        let baseline_published = Arc::strong_count(&store.core().published.load_full());

        for direction in [Direction::Forward, Direction::Reverse] {
            let mut position: Option<crate::import::cursor::Position> = None;
            let mut found = Vec::new();
            let mut pages = 0_usize;
            loop {
                let published = store.core().published.load_full();
                let mut rows = Rows::try_new(
                    published,
                    &store.chain().genesis_hash(),
                    storage.clone(),
                    1..=24,
                    crate::store::Hold::Captured(1),
                )
                .unwrap();
                rows.select_reverse(direction).unwrap();
                if let Some(resume) = position.take() {
                    rows.resume(resume).unwrap();
                }
                let page = rows
                    .copied(&mut shukuzo_core::memory::Charge::default(), &|_| Ok(()), None, target)
                    .unwrap();
                let next_position = rows.into_position();
                assert_eq!(
                    Arc::strong_count(&store.core().published.load_full()),
                    baseline_published,
                    "no publication remains pinned between stateless pages"
                );
                let Some(page) = page else {
                    assert!(next_position.is_done());
                    break;
                };
                pages += 1;
                for row in page {
                    let bytes =
                        crate::file::storage(row.payload()).unwrap().unwrap().bytes.to_vec();
                    found.push((row.block, row.key().to_vec(), bytes));
                }
                position = Some(next_position);
            }
            assert!(pages > 5, "expected multiple stateless pages");
            let mut want = expected.clone();
            if direction == Direction::Reverse {
                want.sort_by(|left, right| right.0.cmp(&left.0).then_with(|| right.1.cmp(&left.1)));
            }
            assert_eq!(found, want);
        }
    }

    /// Random versions of plain, mapped, short and child keys over closed files and open blocks,
    /// and the block, key and whether it lies in the child of each write that changes a value.
    fn versioned(
        random: &mut SplitMix64,
    ) -> (crate::store::drain::tests::History, Vec<(u32, Vec<u8>, bool)>) {
        let (mut written, mut held) = (Vec::new(), std::collections::BTreeMap::new());
        let mut history = crate::store::drain::tests::History::new(64, Vec::new());
        let child = sp_core::storage::ChildInfo::new_default(b"child");
        let map = [83_u8; 32];
        let main = [
            map.to_vec(),
            [&map[..], b"a"].concat(),
            [&map[..], b"ab"].concat(),
            [&map[..], b"b"].concat(),
            b"short".to_vec(),
        ];
        let below = [b"x".to_vec(), b"xy".to_vec()];
        let kinds: Vec<_> = (0..main.len() + below.len())
            .map(|_| (*random.pick(&[100, 75, 50, 5]), *random.pick(&[0, 9, 40, 700, 3_000])))
            .collect();
        for block in 0..150_u32 {
            let writes =
                main.iter().chain(&below).zip(&kinds).filter_map(|(key, (often, size))| {
                    let value = vec![u8::try_from(random.below(251)).unwrap(); *size];
                    let value = if random.chance(10) { None } else { Some(value) };
                    random.chance(*often).then(|| (key.clone(), value))
                });
            let (under, top): (Vec<_>, Vec<_>) = writes.partition(|(key, _)| below.contains(key));
            for (writes, child) in [(&top, false), (&under, true)] {
                for (key, value) in writes {
                    if held.insert(key.clone(), value.clone()).unwrap_or(None) != *value {
                        written.push((64 + block, key.clone(), child));
                    }
                }
            }
            let _ = history.commit(top, vec![(child.clone(), under)]);
            if block < 140 {
                history.store.close_all().unwrap();
            }
        }
        written.sort();
        (history, written)
    }

    #[test]
    fn counts_equal_the_delivered_rows() {
        for seed in 0..2 {
            let mut random = SplitMix64(seed);
            let (history, written) = versioned(&mut random);
            let store = &history.store;
            let entries = [
                (Entry::Main(Entry::of(&[83; 32]).into_owned()), [&[83; 32][..], b"a"].concat()),
                (Entry::Main(Entry::of(b"short").into_owned()), b"short".to_vec()),
                (Entry::Child(Box::from(&b"child"[..])), b"xy".to_vec()),
            ];
            for _ in 0..60 {
                let (entry, prefix) = random.pick(&entries);
                let edge = |random: &mut SplitMix64| {
                    if random.chance(30) {
                        *random.pick(&[64, 127, 128, 191, 192, 213])
                    } else {
                        64 + u32::try_from(random.below(150)).unwrap()
                    }
                };
                let (one, other) = (edge(&mut random), edge(&mut random));
                let blocks = one.min(other)..=one.max(other);
                let direction = *random.pick(&[Direction::Forward, Direction::Reverse]);
                let restricted = random.chance(25);
                let limit = core::num::NonZeroUsize::new(1 + random.below(90)).unwrap();
                let opened = || {
                    let mut rows = Rows::try_new(
                        store.core().published.load_full(),
                        &store.chain().genesis_hash(),
                        Storage::Changes(entry.clone()),
                        blocks.clone(),
                        crate::store::Hold::Captured(*blocks.start()),
                    )
                    .unwrap();
                    rows.select_reverse(direction).unwrap();
                    if restricted {
                        rows.restrict_prefix(prefix.clone()).unwrap();
                    }
                    rows
                };
                let mut workspace = shukuzo_core::memory::Charge::default();
                let (mut rows, mut delivered) = (opened(), Vec::new());
                while let Some(page) =
                    rows.copied(&mut workspace, &|_| Ok(()), None, limit).unwrap()
                {
                    delivered.extend(page.iter().map(|row| (row.block, row.key().to_vec())));
                }
                if direction == Direction::Reverse {
                    delivered.reverse();
                }
                let base = match entry {
                    Entry::Main(key) if !restricted => key.bytes(),
                    _ if restricted => prefix,
                    _ => &[],
                };
                let child = matches!(entry, Entry::Child(_));
                let expected: Vec<_> = written
                    .iter()
                    .filter(|(block, key, under)| {
                        *under == child
                            && blocks.contains(block)
                            && if base == b"short" { key == base } else { key.starts_with(base) }
                    })
                    .map(|(block, key, _)| (*block, key.clone()))
                    .collect();
                assert_eq!(delivered, expected, "seed {seed} {entry:?} {blocks:?} {direction:?}");
                let (mut counter, mut counted) = (opened(), 0);
                while let Some(count) =
                    counter.count_storage(&mut workspace, &|_| Ok(()), None, limit).unwrap()
                {
                    counted += count;
                }
                assert_eq!(
                    counted,
                    delivered.len(),
                    "seed {seed} {entry:?} {blocks:?} {direction:?} {restricted}"
                );
            }
        }
    }

    #[test]
    fn oversized_open_value_is_delivered_alone() {
        let mut history = crate::store::drain::tests::History::new(64, Vec::new());
        let key = [83_u8; 32];
        for len in [1, crate::file::raw::paged::rows::BATCH_BYTES, 1] {
            let _ = history.commit(vec![(key.to_vec(), Some(vec![7; len]))], Vec::new());
        }
        let store = &history.store;
        for direction in [Direction::Forward, Direction::Reverse] {
            let mut rows = Rows::try_new(
                store.core().published.load_full(),
                &store.chain().genesis_hash(),
                Storage::Changes(Entry::Main(Entry::of(&key).into_owned())),
                64..=66,
                crate::store::Hold::Captured(64),
            )
            .unwrap();
            rows.select_reverse(direction).unwrap();
            let mut workspace = shukuzo_core::memory::Charge::default();
            let limit = core::num::NonZeroUsize::new(8).unwrap();
            for _ in 0..3 {
                let page = rows.copied(&mut workspace, &|_| Ok(()), None, limit).unwrap().unwrap();
                assert_eq!(page.len(), 1);
            }
            assert!(rows.copied(&mut workspace, &|_| Ok(()), None, limit).unwrap().is_none());
        }
    }
}
