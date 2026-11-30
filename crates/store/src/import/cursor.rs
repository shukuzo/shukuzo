use core::fmt;
use core::num::NonZeroUsize;
use core::ops::RangeInclusive;
use std::sync::Arc;

use redb::ReadTransaction;
use shukuzo_core::memory::Charge;
use shukuzo_core::merkle::{Entry, Key, StorageBytes};

use crate::StoreError;
use crate::file::{Kind, Storage};
use crate::import::Direction;
use crate::runtime::Metadata;
use crate::schema::FileSchema;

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

pub(crate) fn declared(
    runtimes: &crate::runtime::Cache,
    entry: &Entry,
    declaration: &Metadata,
    blocks: &RangeInclusive<u32>,
) -> Result<Option<FileSchema>, StoreError> {
    if shukuzo_core::schema::registry(&declaration.original().1).is_none() {
        return Err(StoreError::UnknownEntry { block: *blocks.start() });
    }
    let selected = match entry {
        Entry::Main(Key::Prefix(_)) => {
            let Some(storage) = runtimes
                .storage(&declaration.identity(), entry, || Ok(Some(declaration.clone())))?
            else {
                return Err(StoreError::UnknownEntry { block: *blocks.start() });
            };
            Some(FileSchema::Storage(storage))
        }
        Entry::Extrinsics => runtimes
            .table(&declaration.identity(), || Ok(Some(declaration.clone())))?
            .map(|table| FileSchema::Extrinsics { table }),
        Entry::Main(Key::Short(_) | Key::ChildRoots) | Entry::Child(_) | Entry::Index(_) => {
            return Err(StoreError::UnsupportedEntry);
        }
    };
    Ok(selected)
}

/// What one file has served a cursor so far.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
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
    charge: Charge,
    scan_bytes: usize,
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

/// The current reader in a fixed capture, or the position of a reader that follows commits.
#[expect(
    clippy::large_enum_variant,
    reason = "the moving reader keeps its bounded position inline without allocating again after each page"
)]
enum FileProgress {
    Open(Box<FileCursor<'static>>),
    Position(Resume),
}

struct Resume {
    revision: u64,
    file: crate::File,
    scan: crate::file::raw::BlockScan,
    bytes: usize,
}

/// Chronological changes read through a captured or moving publication.
pub struct Rows {
    core: Arc<crate::store::Core>,
    chain: sp_core::H256,
    kind: (Kind, u32),
    prefix: Option<Vec<u8>>,
    reads: Vec<FileReads>,
    file: Option<FileProgress>,
    /// A snapshot read's absence proof: its capture's own, else the store's inventory, as every
    /// point read asks it.
    absent: crate::import::history::point::Absent,
    blocks: RangeInclusive<u32>,
    first: u32,
    direction: Direction,
    after: Option<(u32, Vec<u8>)>,
    workspace: usize,
    done: bool,
    /// The one publication every call reads through, when the reader holds its own; otherwise
    /// each call reads the current one.
    through: Option<Arc<crate::store::Committed>>,
    prepared: Option<Arc<crate::import::Index>>,
    fixed: bool,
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
    File { kind: Kind, record: &'published crate::pin::Kept },
    Generation(Arc<crate::generation::Generation>),
    Bodies,
    Snapshot,
}

type Next = Option<(usize, Option<Vec<crate::file::Row>>)>;

enum Turn {
    Again,
    Done(Next),
}

type Versions<'row> = dyn Iterator<Item = Result<crate::file::Version<'row>, StoreError>> + 'row;
pub(crate) type Receive<'call> =
    dyn for<'row> FnMut(&mut Versions<'row>, usize) -> Result<(), StoreError> + 'call;

enum Consumer<'call> {
    Count(&'call mut usize),
    Versions(&'call mut Receive<'call>),
}

impl Consumer<'_> {
    fn snapshot(&mut self, page: &[crate::file::Row]) -> Result<(), StoreError> {
        let mut versions = page
            .iter()
            .map(|row| crate::file::Version::checked(row.key(), row.block, row.payload()));
        self.receive(&mut versions, page.len())
    }

    fn receive(&mut self, versions: &mut Versions<'_>, retained: usize) -> Result<(), StoreError> {
        match self {
            Self::Count(count) => {
                for version in versions {
                    let _ = version?;
                    **count += 1;
                }
                Ok(())
            }
            Self::Versions(visit) => visit(versions, retained),
        }
    }
}

struct Visit<'call> {
    rows: NonZeroUsize,
    consumer: Consumer<'call>,
}

/// What one read call asks of the cursor and what a failed call must undo.
struct Call<'call> {
    allowance: Option<usize>,
    admit: Option<&'call mut Charge>,
    output: Option<&'call (dyn Fn(usize) -> Result<(), StoreError> + Sync)>,
    active: Option<&'call dyn Fn() -> bool>,
    target: usize,
    workspace: usize,
    cursor_bytes: usize,
    rollback_bytes: usize,
    position_saved: bool,
    original_after: Option<(u32, Vec<u8>)>,
    chronological_read: bool,
    visit: Option<Visit<'call>>,
}

impl Call<'_> {
    fn cancelled(&self) -> bool {
        self.active.is_some_and(|active| !active())
    }
}

impl Rows {
    pub(crate) fn new(
        core: Arc<crate::store::Core>,
        chain: &sp_core::H256,
        kind: Kind,
        blocks: RangeInclusive<u32>,
        workspace: usize,
        hold: crate::store::Hold,
    ) -> Result<Self, StoreError> {
        if matches!(kind, Kind::Chain(crate::file::Chain::Block)) {
            return Err(StoreError::InvalidSource);
        }
        if matches!(kind, Kind::Storage(Storage::Snapshot(_))) && blocks.start() != blocks.end() {
            return Err(StoreError::InvalidRange);
        }
        let first = *blocks.start();
        let from = if matches!(kind, Kind::Storage(Storage::Snapshot(_))) { first } else { 0 };
        Ok(Self {
            core,
            chain: *chain,
            kind: (kind, from),
            prefix: None,
            reads: Vec::new(),
            file: None,
            absent: crate::import::history::point::Absent::Baseline,
            blocks,
            first,
            direction: Direction::Forward,
            after: None,
            workspace,
            done: false,
            through: None,
            prepared: None,
            fixed: false,
            hold,
        })
    }

    /// Reads every call through `published` instead of the current publication: an execution
    /// reads its parent state through its own, which holds its records that no installed
    /// publication names yet. A generation the drain clears meanwhile moves it to the current
    /// publication, which names the drained files.
    pub(crate) fn read_through(&mut self, published: Arc<crate::store::Committed>) {
        self.through = Some(published);
        self.file = None;
    }

    /// Uses the owned source version, including its lineage after it drains.
    pub(crate) fn capture_through(&mut self, published: Arc<crate::store::Committed>) {
        self.read_through(published);
        self.fixed = true;
    }

    /// Reads only the checked files of this prepared Index.
    pub(crate) fn prepared(&mut self, index: Arc<crate::import::Index>) {
        self.prepared = Some(index);
    }

    pub(crate) fn absent(&mut self, block: Option<u32>) {
        self.absent = crate::import::history::point::Absent::Captured(block);
        self.file = None;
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

    fn initial(&self) -> u32 {
        if self.direction == Direction::Reverse { *self.blocks.end() } else { *self.blocks.start() }
    }

    fn boundary(&self, blocks: &RangeInclusive<u32>) -> u32 {
        if self.direction == Direction::Reverse { *blocks.start() } else { *blocks.end() }
    }

    fn row_direction(&self) -> Direction {
        if matches!(self.kind.0, Kind::Storage(Storage::Snapshot(_))) {
            Direction::Forward
        } else {
            self.direction
        }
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

    /// Per file read: the bytes, payloads, metadata and cache hits read so far.
    pub fn reads(&self) -> core::iter::Copied<core::slice::Iter<'_, FileReads>> {
        self.reads.iter().copied()
    }

    /// The portion of `read_with`'s output reservation kept after its returned rows drop:
    /// snapshot tails, read counters and the current position key. Core, lease and prefix
    /// ownership are independent of that reservation.
    pub fn retained_output_bytes(&self) -> Result<usize, StoreError> {
        #[expect(
            clippy::disallowed_methods,
            reason = "An unpositioned cursor keeps no position key."
        )]
        let position = self.after.as_ref().map_or(0, |(_, key)| key.capacity());
        self.retained().checked_add(position).ok_or(StoreError::SizeOverflow)
    }

    fn retained(&self) -> usize {
        self.reads.capacity() * size_of::<FileReads>()
            + match &self.file {
                Some(FileProgress::Open(file)) => size_of::<FileCursor<'_>>() + file.scan_bytes,
                Some(FileProgress::Position(position)) => position.bytes,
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

    /// The allowance the next batch needs, or `None` when no rows remain.
    pub fn required(&mut self) -> Result<Option<usize>, StoreError> {
        self.step(None, None, None, None, 0, None).map(|next| next.map(|(required, _)| required))
    }

    /// The next batch of rows within `allowance` bytes, or `None` when no rows remain.
    pub fn read(&mut self, allowance: usize) -> Result<Option<Vec<crate::file::Row>>, StoreError> {
        self.step(Some(allowance), None, None, None, 0, None)
            .map(|next| next.map(|(_, rows)| rows.expect("a materialized read returns its rows")))
    }

    /// Resolves the current source and admits workspace and output before copying any row.
    /// `workspace` admits temporary bytes; `output` reserves the absolute batch and cursor size.
    /// The output reservation remains held while this cursor owns decoded snapshot tails.
    /// `active` is checked between native steps and within snapshot reconstruction.
    pub fn read_with(
        &mut self,
        workspace: &mut Charge,
        output: &(dyn Fn(usize) -> Result<(), StoreError> + Sync),
        active: Option<&dyn Fn() -> bool>,
    ) -> Result<Option<Vec<crate::file::Row>>, StoreError> {
        self.step(Some(0), Some(workspace), Some(output), active, 0, None)
            .map(|next| next.map(|(_, rows)| rows.expect("a materialized read returns its rows")))
    }

    /// Reads a page with a byte target, including retained cursor memory. The first row may
    /// exceed the target if its full reservation is admitted. On refusal no row is delivered.
    pub fn read_batch_with(
        &mut self,
        workspace: &mut Charge,
        output: &(dyn Fn(usize) -> Result<(), StoreError> + Sync),
        active: Option<&dyn Fn() -> bool>,
        target: NonZeroUsize,
    ) -> Result<Option<Vec<crate::file::Row>>, StoreError> {
        self.step(Some(0), Some(workspace), Some(output), active, target.get(), None)
            .map(|next| next.map(|(_, rows)| rows.expect("a materialized read returns its rows")))
    }

    /// Visits one bounded delivery from captured storage. Its versions borrow the selected source;
    /// the second callback argument counts newly retained rows, including any still pending.
    /// The delivery's limits are rows and bytes. As with `read_with`, the output callback
    /// reserves an absolute size and a first version can exceed the byte target.
    pub fn visit_storage<'call>(
        &mut self,
        workspace: &'call mut Charge,
        output: &'call (dyn Fn(usize) -> Result<(), StoreError> + Sync),
        active: Option<&'call dyn Fn() -> bool>,
        limits: (NonZeroUsize, usize),
        receive: &'call mut Receive<'call>,
    ) -> Result<bool, StoreError> {
        let (rows, bytes) = limits;
        let visit = Visit { rows, consumer: Consumer::Versions(receive) };
        self.storage_step(workspace, output, active, bytes, visit)
    }

    /// Counts one checked selection without owning its rows. A closed region is checked
    /// through its selected versions, including clipped regions and deletions.
    pub fn count_storage(
        &mut self,
        workspace: &mut Charge,
        output: &(dyn Fn(usize) -> Result<(), StoreError> + Sync),
        active: Option<&dyn Fn() -> bool>,
        rows: NonZeroUsize,
    ) -> Result<Option<usize>, StoreError> {
        let mut count = 0;
        let visit = Visit { rows, consumer: Consumer::Count(&mut count) };
        let visited = self.storage_step(workspace, output, active, usize::MAX, visit)?;
        Ok(if visited { Some(count) } else { None })
    }

    fn storage_step<'call>(
        &mut self,
        workspace: &'call mut Charge,
        output: &'call (dyn Fn(usize) -> Result<(), StoreError> + Sync),
        active: Option<&'call dyn Fn() -> bool>,
        bytes: usize,
        visit: Visit<'call>,
    ) -> Result<bool, StoreError> {
        if !self.fixed
            || !matches!(
                self.kind.0,
                Kind::Storage(
                    Storage::Changes(Entry::Main(_) | Entry::Child(_))
                        | Storage::Snapshot(Entry::Main(_) | Entry::Child(_))
                )
            )
        {
            return Err(StoreError::InvalidCursor);
        }
        self.step(Some(0), Some(workspace), Some(output), active, bytes, Some(visit))
            .map(|next| next.is_some())
    }

    fn step<'call>(
        &mut self,
        allowance: Option<usize>,
        admit: Option<&'call mut Charge>,
        output: Option<&'call (dyn Fn(usize) -> Result<(), StoreError> + Sync)>,
        active: Option<&'call dyn Fn() -> bool>,
        target: usize,
        visit: Option<Visit<'call>>,
    ) -> Result<Next, StoreError> {
        let original_first = self.first;
        let original_done = self.done;
        let workspace = if admit.is_some() { 0 } else { self.workspace };
        let mut call = Call {
            allowance,
            admit,
            output,
            active,
            target,
            workspace,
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

    fn drive(&mut self, call: &mut Call<'_>) -> Result<Next, StoreError> {
        loop {
            if let Turn::Done(next) = self.turn(call)? {
                return Ok(next);
            }
        }
    }

    fn turn(&mut self, call: &mut Call<'_>) -> Result<Turn, StoreError> {
        if call.cancelled() {
            return Err(StoreError::QueryClosed);
        }
        if self.done || !self.blocks.contains(&self.first) {
            return Ok(Turn::Done(None));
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
        if (self.fixed || self.prepared.is_some())
            && let Some(FileProgress::Open(file)) = self.file.take()
        {
            return self.read_open(call, file);
        }
        if let Some(prepared) = &self.prepared {
            let prepared = Arc::clone(prepared);
            let Some((file, covered)) = prepared.source(&self.kind.0, self.first) else {
                return Err(StoreError::MissingHistory { block: self.first });
            };
            let blocks = (*covered.start()).max(*self.blocks.start())
                ..=(*covered.end()).min(*self.blocks.end());
            let kind = self.kind.0.clone();
            return self.read_file(call, &kind, file, blocks, 0);
        }
        let core = Arc::clone(&self.core);
        let files = if self.fixed { None } else { Some(core.files.read()) };
        let published = match &self.through {
            Some(published) => Arc::clone(published),
            None => core.published.load_full(),
        };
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
            return Ok(Turn::Done(None));
        };
        if !matches!(&source, Source::File { kind: _, record: _ }) {
            self.file = None;
        }
        match source {
            Source::Generation(generation) => {
                self.read_generation(call, &generation, blocks, &published)
            }
            Source::File { kind, record } => {
                self.read_file(call, &kind, record, blocks, published.published.revision)
            }
            Source::Snapshot => {
                // reason: a reconstructed snapshot reads the publication this cursor
                // reads, an execution's own with its waiting records.
                let publication =
                    Arc::new(crate::state::kept::Publication::new(&core, Arc::clone(&published)));
                drop(published);
                drop(files);
                self.read_snapshot(call, publication)
            }
            Source::Bodies => self.read_bodies(call, &published, blocks),
        }
    }

    fn keep_position(&mut self, call: &mut Call<'_>) {
        if !call.position_saved {
            call.position_saved = true;
            call.original_after = self.after.take();
        }
    }

    fn pass(&mut self, call: &mut Call<'_>, blocks: &RangeInclusive<u32>) -> Turn {
        self.keep_position(call);
        self.advance(self.boundary(blocks));
        Turn::Again
    }

    fn deliver(
        &mut self,
        call: &mut Call<'_>,
        required: usize,
        rows: Option<Vec<crate::file::Row>>,
    ) -> Turn {
        if let Some(rows) = &rows {
            self.keep_position(call);
            self.after = rows.last().map(|row| (row.block, Vec::from(row.key())));
        }
        Turn::Done(Some((required, rows)))
    }

    fn read_generation(
        &mut self,
        call: &mut Call<'_>,
        generation: &Arc<crate::generation::Generation>,
        blocks: RangeInclusive<u32>,
        published: &crate::store::Committed,
    ) -> Result<Turn, StoreError> {
        let after = self
            .after
            .as_ref()
            .map(|(block, key)| crate::generation::Resume { block: *block, key });
        let retained = self.retained() + call.rollback_bytes;
        let direction = self.direction;
        let (entry, prefix) = if self.is_merkle() {
            (None, None)
        } else {
            (
                Some(self.entry().expect("a storage generation source has an entry")),
                Some(self.entry_prefix()),
            )
        };
        if self.fixed {
            let source = published.lineage(generation);
            if call.visit.is_some() {
                return self.visit_generation(call, source.changes(), blocks);
            }
            let next = crate::generation::lineage_next(
                source.changes(),
                entry,
                prefix,
                blocks.clone(),
                after.as_ref(),
                direction,
                |key, block, value| generation_row(call, retained, key, block, value.as_ref()),
            )?;
            return Ok(match next {
                Some((required, rows)) => self.deliver(call, required, rows),
                None => self.pass(call, &blocks),
            });
        }
        let next = generation.ordered_next(
            entry,
            prefix,
            blocks.clone(),
            after.as_ref(),
            direction,
            |key, block, value| generation_row(call, retained, key, block, value.as_ref()),
        )?;
        match next {
            crate::generation::Lookup::Cleared => {
                // reason: a cleared generation's rows lie in the files the drain
                // installed, which the lease keeps and a later publication names,
                // so a held publication moves on, as a kept reader's does.
                if let Some(through) = &mut self.through {
                    *through = self.core.published.load_full();
                }
                Ok(Turn::Again)
            }
            crate::generation::Lookup::Absent => Ok(self.pass(call, &blocks)),
            crate::generation::Lookup::Found((required, rows)) => {
                Ok(self.deliver(call, required, rows))
            }
        }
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
        let entry = self.entry().ok_or(StoreError::InvalidCursor)?;
        let visit = call.visit.as_mut().ok_or(StoreError::InvalidCursor)?;
        let output = call.output.ok_or(StoreError::MissingAdmission)?;
        let held = self.retained() + call.cursor_bytes + call.rollback_bytes;
        let Some((last, versions)) = crate::generation::lineage_storage(
            changes,
            entry,
            self.entry_prefix(),
            blocks.clone(),
            after.as_ref(),
            self.direction,
            (visit.rows.get(), call.target),
        ) else {
            return Ok(self.pass(call, &blocks));
        };
        let (block, key) = last;
        let required = held.checked_add(key.len()).ok_or(StoreError::SizeOverflow)?;
        output(required)?;
        let read = versions.len();
        visit.consumer.receive(&mut versions.map(Ok), read)?;
        let key = Vec::from(key);
        self.keep_position(call);
        self.after = Some((block, key));
        Ok(Turn::Done(Some((required, None))))
    }

    fn reserve_reads(&mut self, call: &Call<'_>, file: &crate::File) -> Result<(), StoreError> {
        if self.reads.iter().any(|row| row.file == *file) {
            return Ok(());
        }
        let retained = self.retained() + call.rollback_bytes + call.cursor_bytes;
        crate::file::raw::room(&mut self.reads, |bytes| match call.output {
            Some(output) => output(retained.checked_add(bytes).ok_or(StoreError::SizeOverflow)?),
            None => Ok(()),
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
        revision: u64,
    ) -> Result<Turn, StoreError> {
        let file = record.record().file;
        let resume = self.file.take();
        self.reserve_reads(call, &file)?;
        let pin = record.held(&self.chain, kind);
        let (region, opening) = pin.region()?;
        let region_bytes = pin.region_bytes(&region)?;
        let page_workspace = if call.admit.is_some() { region_bytes } else { self.workspace };
        let prefix_bytes = self.prefix.as_ref().map(Vec::len).unwrap_or(0);
        let workspace = region_bytes.checked_add(prefix_bytes).ok_or(StoreError::SizeOverflow)?;
        let charge = file_workspace(call, workspace)?;
        let fixed = self.fixed || self.prepared.is_some();
        let owner = if fixed { size_of::<FileCursor<'_>>() } else { 0 };
        if let Some(output) = call.output {
            output(self.retained() + owner + call.rollback_bytes + call.cursor_bytes)?;
        }
        let scanned = FilePosition { file, first: self.first, blocks };
        let cursor = FileOpen { scanned, workspace, charge };
        if fixed {
            let pages = pin.owned().into_region(&region, opening, page_workspace)?;
            let cursor = self.open_cursor(pages, cursor)?;
            return self.read_open(call, Box::new(cursor));
        }
        let pages = pin.opened(&region, opening, page_workspace)?;
        let mut cursor = self.open_cursor(pages, cursor)?;
        if let Some(FileProgress::Position(resume)) = resume.filter(|resume| {
            matches!(resume, FileProgress::Position(resume) if resume.revision == revision && resume.file == file)
        }) {
            cursor.rows.restore_block_scan(resume.scan);
        }
        let result = self.read_page(call, &mut cursor, owner);
        let resumable = result.is_ok() || !call.chronological_read;
        if !self.done && !matches!(result, Ok(Turn::Again)) && resumable {
            let (scan, bytes) = cursor.rows.take_block_scan()?;
            self.file = Some(FileProgress::Position(Resume { revision, file, scan, bytes }));
        }
        result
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
        let scan_bytes = rows.block_scan_bytes()?;
        if let Some((block, key)) = &self.after {
            rows.seek_after(*block, key);
        }
        Ok(FileCursor {
            position: scanned,
            workspace,
            charge,
            scan_bytes,
            counted: [0; COUNTERS],
            rows,
        })
    }

    fn read_open(
        &mut self,
        call: &mut Call<'_>,
        mut cursor: Box<FileCursor<'static>>,
    ) -> Result<Turn, StoreError> {
        if call
            .admit
            .as_ref()
            .is_some_and(|admit| !crate::import::same(admit.budget(), cursor.charge.budget()))
        {
            cursor.charge = file_workspace(call, cursor.workspace)?;
        }
        let result = self.read_page(call, &mut cursor, size_of::<FileCursor<'_>>());
        let in_source =
            cursor.position.first == self.first || cursor.position.blocks.contains(&self.first);
        let counting = matches!(call.visit, Some(Visit { rows: _, consumer: Consumer::Count(_) }));
        let retained = !self.done && in_source && !counting;
        if matches!(result, Ok(Turn::Done(Some(_)))) && retained {
            cursor.position.first = self.first;
            self.file = Some(FileProgress::Open(cursor));
        }
        result
    }

    fn read_page(
        &mut self,
        call: &mut Call<'_>,
        cursor: &mut FileCursor<'_>,
        owner: usize,
    ) -> Result<Turn, StoreError> {
        let held = self.retained() + call.rollback_bytes + call.cursor_bytes + owner;
        if let Some(output) = call.output {
            output(held + cursor.scan_bytes)?;
        }
        if let Some(Visit { rows: _, consumer: Consumer::Count(count) }) = &mut call.visit {
            let exact = match self.entry() {
                Some(Entry::Main(Key::Short(key))) => Some(key.as_ref()),
                _ => None,
            };
            call.chronological_read = true;
            let checked = cursor.rows.count_storage(exact, call.active);
            self.record_file_reads(cursor);
            **count = checked?;
            let _ = self.pass(call, &cursor.position.blocks);
            return Ok(Turn::Done(Some((held + cursor.scan_bytes, None))));
        }
        let next = cursor.rows.required_with(Some(&|| call.cancelled()));
        self.record_file_reads(cursor);
        if call.cancelled() {
            return Err(StoreError::QueryClosed);
        }
        let blocks = &cursor.position.blocks;
        let Some(next) = next? else { return Ok(self.pass(call, blocks)) };
        let required = next.checked_add(held).ok_or(StoreError::CountOverflow)?;
        if let Some(visit) = &mut call.visit {
            let output = call.output.ok_or(StoreError::MissingAdmission)?;
            output(required)?;
            let exact = match self.entry() {
                Some(Entry::Main(Key::Short(key))) => Some(key.as_ref()),
                _ => None,
            };
            call.chronological_read = true;
            let Consumer::Versions(receive) = &mut visit.consumer else {
                unreachable!("the count consumes its selected region before value delivery")
            };
            cursor.rows.visit_storage(visit.rows.get(), call.target, exact, *receive)?;
            self.record_file_reads(cursor);
            if let Some((block, key)) = cursor.rows.take_scanned() {
                self.keep_position(call);
                self.scanned(block, key);
            }
            return Ok(Turn::Done(Some((required, None))));
        }
        let awaiting = Turn::Done(Some((required, None)));
        let Some(allowance) = call.allowance else { return Ok(awaiting) };
        let allowance = if let Some(output) = call.output {
            let target = call.target.max(required);
            output(target)?;
            target
        } else {
            allowance
        };
        if allowance < required {
            return Err(StoreError::InsufficientMemory);
        }
        call.chronological_read = true;
        let page = cursor.rows.read(allowance - held);
        self.record_file_reads(cursor);
        let page = page?.expect("a required native page is present");
        let page = self.trim_page(call, &mut cursor.rows, page);
        Ok(Turn::Done(Some((required, Some(page)))))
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

    fn trim_page(
        &mut self,
        call: &mut Call<'_>,
        rows: &mut crate::file::raw::paged::rows::BlockRows<'_>,
        mut page: Vec<crate::file::Row>,
    ) -> Vec<crate::file::Row> {
        let direction = self.row_direction();
        page.retain(|row| {
            self.after.as_ref().is_none_or(|(block, key)| {
                follows(&(row.block, row.key()), &(*block, key.as_slice()), direction)
            })
        });
        if let Some(Entry::Main(Key::Short(key))) = self.entry() {
            page.retain(|row| row.key() == key.as_ref());
        }
        if let Some((block, key)) = rows.take_scanned() {
            self.keep_position(call);
            self.scanned(block, key);
        }
        page
    }

    fn read_snapshot(
        &mut self,
        call: &mut Call<'_>,
        publication: Arc<crate::state::kept::Publication>,
    ) -> Result<Turn, StoreError> {
        let entry = snapshot_entry(&self.kind.0, *self.blocks.start())?;
        let admit = call.admit.as_deref_mut().ok_or(StoreError::MissingAdmission)?;
        let mut page_memory = admit.split(0);
        let output = call.output.ok_or(StoreError::MissingAdmission)?;
        let point = *self.blocks.start();
        let entry_prefix: &[u8] = match entry {
            Entry::Main(key) => key.bytes(),
            Entry::Child(_) | Entry::Extrinsics | Entry::Index(_) => &[],
        };
        let prefix = self.prefix.as_deref().unwrap_or(entry_prefix);
        let position_bytes = call.cursor_bytes + call.rollback_bytes;
        let counters = &mut self.reads;
        let page_rows = usize::try_from(crate::file::PAGE_ROWS).expect("a page's rows fit usize");
        let limit = crate::import::history::point::Limit {
            rows: match &call.visit {
                Some(visit) => visit.rows.get().min(page_rows),
                None => page_rows,
            },
            bytes: crate::file::PAGE_BYTES,
        };
        let (page, reads) = crate::import::history::point::read(
            publication,
            &self.chain,
            entry,
            self.hold.at(point),
            prefix,
            self.after.as_ref().map(|(_, key)| key.as_slice()),
            limit,
            self.absent,
            // reason: a snapshot delivery labels each row with its point.
            crate::import::history::point::Provenance::Applied,
            &mut page_memory,
            &mut |file| reserve_counter(counters, output, position_bytes, &file),
            call.active,
        );
        for FileReads { file, bytes, payloads, metadata, cached } in reads {
            self.record_reads(&file, &[bytes, payloads, metadata, cached]);
        }
        let Some(mut page) = page? else {
            self.done = true;
            return Ok(Turn::Done(None));
        };
        let last = page.last().map(|row| (row.block, row.key()));
        #[expect(
            clippy::disallowed_methods,
            reason = "an empty snapshot batch keeps no new cursor key"
        )]
        let last_bytes = last.map_or(0, |(_, key)| key.len());
        let required = self.retained()
            + call.rollback_bytes
            + page.capacity() * size_of::<crate::file::Row>()
            + page.iter().map(crate::file::raw::Row::capacity).sum::<usize>()
            + call.cursor_bytes
            + last_bytes;
        output(required)?;
        let after = last.map(|(_, key)| (point, Vec::from(key)));
        page.retain(|row| row.payload().first() != Some(&0));
        for row in &mut page {
            row.block = point;
        }
        if let Some(visit) = &mut call.visit {
            drop(page_memory);
            visit.consumer.snapshot(&page)?;
            self.keep_position(call);
            self.after = after;
            return Ok(Turn::Done(Some((required, None))));
        }
        self.keep_position(call);
        self.after = after;
        Ok(Turn::Done(Some((required, Some(page)))))
    }

    fn read_bodies(
        &mut self,
        call: &mut Call<'_>,
        published: &crate::store::Committed,
        blocks: RangeInclusive<u32>,
    ) -> Result<Turn, StoreError> {
        #[expect(
            clippy::disallowed_methods,
            reason = "without a finalized head the body source has no blocks beyond genesis"
        )]
        let finalized = published.published.finalized.map_or(0, |(number, _)| number);
        let next = body_next(
            &published.read,
            blocks.clone(),
            finalized,
            self.direction,
            self.after.as_ref().map(|(block, _)| *block),
            |number, version, body| {
                // reason: a body row is its four-byte key, its tag and the body.
                let (key, payload) = (4_usize, body.len().saturating_add(1));
                let held = call
                    .workspace
                    .checked_add(self.retained() + call.rollback_bytes)
                    .ok_or(StoreError::SizeOverflow)?;
                let required = held
                    .checked_add(size_of::<crate::file::Row>() + key * 2)
                    .and_then(|bytes| bytes.checked_add(call.cursor_bytes))
                    .and_then(|bytes| bytes.checked_add(payload))
                    .ok_or(StoreError::SizeOverflow)?;
                let rows = match call.allowance {
                    None => None,
                    Some(allowance) => {
                        let allowance = if let Some(output) = call.output {
                            output(required)?;
                            required
                        } else {
                            allowance
                        };
                        if allowance < required {
                            return Err(StoreError::InsufficientMemory);
                        }
                        Some(vec![crate::file::raw::body(number, version, &[body], allowance)?])
                    }
                };
                Ok((required, rows))
            },
        )?;
        match next {
            None => Ok(self.pass(call, &blocks)),
            Some((required, rows)) => Ok(self.deliver(call, required, rows)),
        }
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
        source(&self.kind, &self.blocks, next, self.direction, published)
    }

    fn is_merkle(&self) -> bool {
        matches!(self.kind.0, Kind::Chain(crate::file::Chain::Merkle))
    }
    fn entry(&self) -> Option<&Entry> {
        match &self.kind.0 {
            Kind::Storage(Storage::Changes(entry) | Storage::Snapshot(entry)) => Some(entry),
            Kind::Chain(_) => None,
        }
    }
    fn entry_prefix(&self) -> &[u8] {
        if let Some(prefix) = &self.prefix {
            return prefix;
        }
        match self.entry() {
            Some(Entry::Main(key)) => key.bytes(),
            _ => &[],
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
            || matches!(self.entry(), Some(Entry::Main(Key::Short(short))) if follows(&key[..], short.as_ref(), direction))
        {
            self.advance(block);
        } else {
            self.after = Some((block, key));
        }
    }
}

fn file_workspace(call: &mut Call<'_>, bytes: usize) -> Result<Charge, StoreError> {
    let Some(admit) = call.admit.as_deref_mut() else { return Ok(Charge::default()) };
    let mut charge = admit.split(0);
    crate::finality::admission(&mut charge, bytes)?;
    Ok(charge)
}

fn snapshot_entry(kind: &Kind, block: u32) -> Result<&Entry, StoreError> {
    match kind {
        Kind::Storage(Storage::Snapshot(entry @ (Entry::Main(_) | Entry::Child(_)))) => Ok(entry),
        Kind::Storage(_) | Kind::Chain(_) => Err(StoreError::MissingHistory { block }),
    }
}

fn reserve_counter(
    counters: &mut Vec<FileReads>,
    output: &(dyn Fn(usize) -> Result<(), StoreError> + Sync),
    position_bytes: usize,
    file: &crate::File,
) -> Result<(), StoreError> {
    if !counters.iter().any(|row| row.file == *file) {
        let retained = counters.capacity() * size_of::<FileReads>() + position_bytes;
        crate::file::raw::room(counters, |bytes| {
            output(retained.checked_add(bytes).ok_or(StoreError::SizeOverflow)?)
        })?;
        counters.push(FileReads { file: *file, bytes: 0, payloads: 0, metadata: 0, cached: 0 });
    }
    Ok(())
}

fn generation_row(
    call: &Call<'_>,
    retained: usize,
    key: &[u8],
    block: u32,
    value: Option<&StorageBytes<&[u8]>>,
) -> Result<(usize, Option<Vec<crate::file::Row>>), StoreError> {
    use crate::file::raw::StorageRow as _;
    let payload = crate::file::Row::payload_bytes(value.copied());
    let held = call.workspace.checked_add(retained).ok_or(StoreError::SizeOverflow)?;
    let required = held
        .checked_add(size_of::<crate::file::Row>())
        .and_then(|bytes| bytes.checked_add(call.cursor_bytes))
        .and_then(|bytes| key.len().checked_mul(2).and_then(|twice| bytes.checked_add(twice)))
        .and_then(|bytes| bytes.checked_add(payload))
        .ok_or(StoreError::SizeOverflow)?;
    let rows = match call.allowance {
        None => None,
        Some(allowance) => {
            let allowance = if let Some(output) = call.output {
                output(required)?;
                required
            } else {
                allowance
            };
            if allowance < required {
                return Err(StoreError::InsufficientMemory);
            }
            Some(vec![crate::file::raw::storage(key, block, value.copied(), allowance)?])
        }
    };
    Ok((required, rows))
}

/// The next block's open body after `after` in the walk's order, passed to `receive` with its
/// state version and its body row.
fn body_next<T>(
    read: &ReadTransaction,
    blocks: RangeInclusive<u32>,
    finalized: u32,
    direction: Direction,
    after: Option<u32>,
    receive: impl FnOnce(u32, sp_storage::StateVersion, &[u8]) -> Result<T, StoreError>,
) -> Result<Option<T>, StoreError> {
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
    let Some(row) = ordered(crate::block::rows(read, blocks, finalized)?, direction).next() else {
        return Ok(None);
    };
    let (key, row) = row?;
    let key = key.value();
    let Some(version) = crate::block::version(row.value().body) else {
        return Err(StoreError::MissingBody { block: key.number });
    };
    let Some(body) = bodies.get(key)? else { return Err(StoreError::MissingRecord) };
    // reason: the cursor hands the open row on as a body file's row, whose readers refuse a
    // malformed body as a malformed source; the open row's damage is the store's.
    for extrinsic in crate::block::extrinsics(body.value(), crate::block::damaged)? {
        let _ = extrinsic?;
    }
    receive(key.number, version, body.value()).map(Some)
}

struct Candidate<'published> {
    start: u32,
    end: u32,
    priority: u8,
    source: Source<'published>,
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
        kinds: [Option<&(Kind, u32)>; 2],
    ) {
        let range = match self.direction {
            Direction::Forward => (*self.blocks.start()).max(self.next)..=*self.blocks.end(),
            Direction::Reverse => *self.blocks.start()..=(*self.blocks.end()).min(self.next),
        };
        for (kind, _) in kinds.into_iter().flatten() {
            let Some(record) = catalogue.source(kind, &range, self.direction) else { continue };
            let blocks = record.record().range.blocks();
            self.consider(
                selected,
                Candidate {
                    start: *blocks.start(),
                    end: *blocks.end(),
                    priority: 0,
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
            candidate.end > held.end
                || candidate.end == held.end && candidate.priority < held.priority
        } else {
            (candidate.start, candidate.priority) < (held.start, held.priority)
        }
    }
}

pub(crate) fn source<'published>(
    kind: &(Kind, u32),
    blocks: &RangeInclusive<u32>,
    next: u32,
    direction: Direction,
    published: &'published crate::store::Published,
) -> Option<(Source<'published>, RangeInclusive<u32>)> {
    select_source(kind, blocks, next, direction, &published.catalogue, &published.generations)
}

/// Selects the next body chunk from the identities the block capture owns.
pub(crate) fn body_source<'capture>(
    blocks: &RangeInclusive<u32>,
    next: u32,
    direction: Direction,
    catalogue: &'capture crate::store::Catalogue,
) -> Option<(Source<'capture>, RangeInclusive<u32>)> {
    let kind = (Kind::Storage(Storage::Changes(Entry::Extrinsics)), 0);
    select_source(&kind, blocks, next, direction, catalogue, &[])
}

fn select_source<'published>(
    kind: &(Kind, u32),
    blocks: &RangeInclusive<u32>,
    next: u32,
    direction: Direction,
    catalogue: &'published crate::store::Catalogue,
    generations: &[crate::store::LiveGeneration],
) -> Option<(Source<'published>, RangeInclusive<u32>)> {
    let wanted = &kind.0;
    let entry = match wanted {
        Kind::Storage(Storage::Changes(entry) | Storage::Snapshot(entry)) => Some(entry),
        Kind::Chain(_) => None,
    };
    if matches!(wanted, Kind::Storage(Storage::Snapshot(_))) {
        let point = *blocks.start();
        return Some((
            match catalogue.get(kind) {
                Some(record) => Source::File { kind: wanted.clone(), record },
                None => Source::Snapshot,
            },
            point..=point,
        ));
    }
    let snapshot = if matches!(entry, Some(Entry::Extrinsics)) {
        Some((Kind::Storage(Storage::Snapshot(Entry::Extrinsics)), 0))
    } else {
        None
    };
    let kinds = [Some(kind), snapshot.as_ref()];
    let walk = Walk { blocks, next, direction };
    let mut selected = None;
    walk.consider_files(&mut selected, catalogue, kinds);
    let closed = selected.as_ref().map(|file| (file.start, file.end));
    if matches!(entry, Some(Entry::Extrinsics)) {
        walk.consider(
            &mut selected,
            Candidate {
                start: *blocks.start(),
                end: *blocks.end(),
                priority: 2,
                source: Source::Bodies,
            },
        );
    } else if !matches!(entry, Some(Entry::Index(_))) {
        for crate::store::LiveGeneration { ordinal: _, blocks: range, generation } in generations {
            walk.consider(
                &mut selected,
                Candidate {
                    start: *range.start(),
                    end: *range.end(),
                    priority: 2,
                    source: Source::Generation(Arc::clone(generation)),
                },
            );
        }
    }
    let Candidate { mut start, mut end, priority, source } = selected?;
    // A closed range wins over open writes and over a later-starting overlapping file.
    if priority > 0 {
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

    use crate::file::{Kind, Storage};
    use crate::import::cursor::{Direction, Rows};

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
            let mut rows = Rows::new(
                Arc::clone(store.core()),
                &store.chain().genesis_hash(),
                Kind::Storage(Storage::Changes(Entry::Main(Entry::of(b"wanted").into_owned()))),
                1..=64,
                crate::file::READ_BYTES,
                crate::store::Hold::Work(store.core().lease(*(1..=64).start())),
            )
            .unwrap();
            rows.select_reverse(direction).unwrap();
            let mut found = Vec::new();
            while let Some(required) = rows.required().unwrap() {
                found.extend(rows.read(required).unwrap().unwrap());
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
            let wanted = Kind::Storage(Storage::Changes(entry));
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
            let mut rows = Rows::new(
                Arc::clone(store.core()),
                &store.chain().genesis_hash(),
                wanted.clone(),
                1..=64,
                0,
                crate::store::Hold::Work(store.core().lease(*(1..=64).start())),
            )
            .unwrap();
            for direction in [Direction::Forward, Direction::Reverse] {
                let reverse = direction == Direction::Reverse;
                rows.select_reverse(direction).unwrap();
                for (from, to, closed) in super::ordered(
                    [(1, 16, false), (17, 32, true), (33, 48, true), (49, 64, false)].into_iter(),
                    direction,
                ) {
                    rows.first = if reverse { to } else { from };
                    // reason: storage rows outside the closed ranges have no source, so
                    // selection moves to the next closed range in the scan's direction.
                    let expected = if closed || body {
                        Some(from..=to)
                    } else {
                        super::ordered([17..=32, 33..=48].into_iter(), direction).find(|closed| {
                            if reverse { closed.end() < &from } else { closed.start() > &to }
                        })
                    };
                    let Some((source, blocks)) = rows.next_source(&catalogue) else {
                        assert_eq!(expected, None, "{from}..={to}");
                        continue;
                    };
                    assert_eq!(Some(blocks), expected);
                    if body && !closed {
                        assert!(matches!(source, super::Source::Bodies));
                    } else {
                        assert!(
                            matches!(source, super::Source::File { kind, .. } if kind == wanted)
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
                    matches!(rows.next_source(&catalogue).unwrap().0,super::Source::File { kind, record } if kind == snapshot && *record.record().range.blocks().start() == 48)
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
            let mut rows = Rows::new(
                Arc::clone(store.core()),
                &store.chain().genesis_hash(),
                Kind::Storage(Storage::Changes(Entry::Main(Entry::of(b"a").into_owned()))),
                1..=3,
                0,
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

    /// A cursor reading through a held publication whose generation the drain clears moves to the
    /// current publication instead of selecting the cleared generation again.
    #[test]
    fn a_held_publication_moves_past_a_cleared_generation() {
        let directory = shukuzo_test_utils::directory::scratch();
        let store = crate::store::tests::open(
            directory.path(),
            &[shukuzo_test_support::spec::small_genesis()],
        );
        let generation = crate::generation::Generation::new(Arc::new(event_listener::Event::new()));
        generation
            .append(&(1..=3).map(crate::generation::tests::changes).collect::<Vec<_>>())
            .unwrap();
        let drained = store.core().facts();
        let mut held = drained.clone();
        held.generations = Arc::new(vec![crate::store::LiveGeneration {
            ordinal: 1,
            blocks: 1..=3,
            generation: Arc::clone(&generation),
        }]);
        store.core().install(store.core().opened(held).unwrap());
        let permit = |_: usize| Ok(());
        let mut rows = Rows::new(
            Arc::clone(store.core()),
            &store.chain().genesis_hash(),
            Kind::Storage(Storage::Changes(Entry::Main(Entry::of(b"a").into_owned()))),
            1..=3,
            0,
            crate::store::Hold::Work(store.core().lease(*(1..=3).start())),
        )
        .unwrap();
        rows.read_through(store.core().published.load_full());
        let first = rows
            .read_with(&mut shukuzo_core::memory::Charge::default(), &permit, None)
            .unwrap()
            .unwrap();
        assert_eq!(first[0].block, 1);
        store.core().install(store.core().opened(drained).unwrap());
        drop(generation.clear());
        assert!(
            rows.read_with(&mut shukuzo_core::memory::Charge::default(), &permit, None)
                .unwrap()
                .is_none()
        );
    }

    #[test]
    fn unreadable_source_preserves_cursor_position() {
        let directory = shukuzo_test_utils::directory::scratch();
        let store = crate::store::tests::open(
            directory.path(),
            &[shukuzo_test_support::spec::small_genesis()],
        );
        let kind = Kind::Storage(Storage::Changes(Entry::Main(Entry::of(b"key").into_owned())));
        let file = crate::File::import(&mut &b"unopened cursor source"[..]).unwrap();
        let mut published = store.core().facts();
        published
            .insert(
                store.core(),
                &(kind.clone(), 1),
                &crate::file::Record {
                    file,
                    range: crate::file::Range::Changes(1..=2),
                    crc: 0,
                    writes: crate::file::LogicalWrites::default(),
                },
            )
            .unwrap();
        store.core().install(store.core().opened(published).unwrap());
        let mut rows = Rows::new(
            Arc::clone(store.core()),
            &store.chain().genesis_hash(),
            kind,
            1..=2,
            0,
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
        assert_eq!(error.kind(), crate::ErrorKind::Backend);
        assert_eq!(output_calls.load(Ordering::Relaxed), 1);
        assert_eq!(
            rows.reads,
            [super::FileReads { file, bytes: 0, payloads: 0, metadata: 0, cached: 0 }]
        );
        assert_eq!(rows.first, 1);
        assert!(rows.after.is_none());
        assert!(!rows.done);
        assert!(!store.core().directory.join(file.name()).exists());

        rows.capture_through(store.core().published.load_full());
        let count = rows.count_storage(
            &mut shukuzo_core::memory::Charge::default(),
            &permit_output,
            None,
            core::num::NonZeroUsize::MIN,
        );
        assert_eq!(count.unwrap_err().kind(), crate::ErrorKind::Backend);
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
                    crate::changes::Changes::new(
                        number,
                        sp_storage::StateVersion::V1,
                        if number == 2 { vec![(b"a".to_vec(), Some(vec![9]))] } else { Vec::new() },
                        Vec::new(),
                        Vec::new(),
                    )
                    .unwrap(),
                )])
                .unwrap();
            crate::store::LiveGeneration { ordinal: number, blocks: number..=number, generation }
        });
        published.generations = Arc::new(rows.collect());
        store.core().install(store.core().opened(published).unwrap());
        let mut rows = Rows::new(
            Arc::clone(store.core()),
            &store.chain().genesis_hash(),
            Kind::Storage(Storage::Changes(Entry::Main(Entry::of(b"a").into_owned()))),
            1..=2,
            0,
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
        let kind = Kind::Storage(Storage::Changes(Entry::Main(Entry::of(&key).into_owned())));
        for direction in [Direction::Forward, Direction::Reverse] {
            let mut rows = Rows::new(
                Arc::clone(store.core()),
                &store.chain().genesis_hash(),
                kind.clone(),
                values.clone(),
                crate::file::READ_BYTES,
                crate::store::Hold::Captured(1),
            )
            .unwrap();
            rows.capture_through(Arc::clone(&publication));
            rows.select_reverse(direction).unwrap();
            let minimum = rows.required().unwrap().unwrap();
            let target = core::num::NonZeroUsize::new(minimum + 512).unwrap();
            let limit = 64 << 20;
            let budget = Arc::new(shukuzo_core::memory::Budget::new(limit).unwrap());
            let mut workspace = budget.charge(0).unwrap();
            let first =
                rows.read_batch_with(&mut workspace, &|_| Ok(()), None, target).unwrap().unwrap();
            assert!(first.len() > 1 && first.len() < 64);
            assert!(budget.remaining_shared() < limit);
            let mut found: Vec<_> = first.into_iter().map(|row| row.block).collect();
            while let Some(page) =
                rows.read_batch_with(&mut workspace, &|_| Ok(()), None, target).unwrap()
            {
                found.extend(page.into_iter().map(|row| row.block));
            }
            assert_eq!(found, super::ordered(values.clone(), direction).collect::<Vec<_>>());
            assert_eq!(budget.remaining_shared(), limit);

            let clipped = 3..=62;
            let mut counter = Rows::new(
                Arc::clone(store.core()),
                &store.chain().genesis_hash(),
                kind.clone(),
                clipped.clone(),
                crate::file::READ_BYTES,
                crate::store::Hold::Captured(1),
            )
            .unwrap();
            counter.capture_through(Arc::clone(&publication));
            counter.select_reverse(direction).unwrap();
            checked_count(&mut counter, clipped.count(), &mut workspace, &budget, target);
        }
    }

    fn checked_count(
        counter: &mut Rows,
        expected: usize,
        workspace: &mut shukuzo_core::memory::Charge,
        budget: &shukuzo_core::memory::Budget,
        bound: core::num::NonZeroUsize,
    ) {
        let initial = budget.remaining_shared();
        let boundary = counter.first;
        let refused = counter.count_storage(
            workspace,
            &|_| Err(crate::StoreError::InsufficientMemory),
            None,
            bound,
        );
        assert_eq!(refused.unwrap_err().kind(), crate::ErrorKind::Exhausted);
        assert_eq!(counter.first, boundary);
        assert_eq!(budget.remaining_shared(), initial);

        let calls = parking_lot::Mutex::new(0_usize);
        let active = || {
            let mut called = calls.lock();
            *called += 1;
            *called < 10
        };
        let cancelled = counter.count_storage(workspace, &|_| Ok(()), Some(&active), bound);
        assert!(matches!(cancelled, Err(crate::StoreError::QueryClosed)));
        assert_eq!(counter.first, boundary);
        assert_eq!(budget.remaining_shared(), initial);
        assert_eq!(
            counter.count_storage(workspace, &|_| Ok(()), None, bound).unwrap(),
            Some(expected),
        );
        assert_eq!(counter.count_storage(workspace, &|_| Ok(()), None, bound).unwrap(), None);
        assert_eq!(budget.remaining_shared(), initial);
    }

    #[test]
    fn chronological_slice_reads_every_block() {
        let directory = shukuzo_test_utils::directory::scratch();
        let store = crate::store::tests::open_with_blocks_per_file(
            directory.path(),
            &[shukuzo_test_support::spec::small_genesis()],
            512,
        );
        let key = [71_u8; 32];
        let value = vec![6_u8; 16 << 10];
        let native = (1..=256_u32)
            .map(|block| {
                crate::close::tests::change(
                    crate::generation::KeyRef::Storage { child: None, key: &key },
                    block,
                    Some(StorageBytes::inline(&value)),
                )
                .unwrap()
            })
            .collect();
        crate::close::tests::segment_rows(&store, native).unwrap();
        let mut rows = Rows::new(
            Arc::clone(store.core()),
            &store.chain().genesis_hash(),
            Kind::Storage(Storage::Changes(Entry::Main(Entry::of(&key).into_owned()))),
            1..=256,
            crate::file::READ_BYTES,
            crate::store::Hold::Work(store.core().lease(*(1..=256).start())),
        )
        .unwrap();
        let required = rows.required().unwrap().unwrap();
        assert!(required >= value.len());
        let mut found = Vec::new();
        while let Some(required) = rows.required().unwrap() {
            found.extend(rows.read(required).unwrap().unwrap());
        }
        assert_eq!(found.len(), 256);
        for (index, row) in found.iter().enumerate() {
            assert_eq!(row.block, index as u32 + 1);
            assert_eq!(row.key(), key);
            assert_eq!(
                crate::file::storage(row.payload()).unwrap(),
                Some(StorageBytes::inline(value.as_slice()))
            );
        }
    }

    #[test]
    fn chronological_merkle_progress_past_a_storage_block_keeps_the_block_start() {
        for later_merkle in [false, true] {
            let directory = shukuzo_test_utils::directory::scratch();
            let store = crate::store::tests::open(
                directory.path(),
                &[shukuzo_test_support::spec::small_genesis()],
            );
            let mut native = vec![
                crate::close::tests::change(
                    crate::generation::KeyRef::Merkle(b""),
                    1,
                    Some(StorageBytes::inline(b"one")),
                )
                .unwrap(),
            ];
            native.push(
                crate::close::tests::change(
                    crate::generation::KeyRef::Storage { child: None, key: b"other" },
                    2,
                    Some(StorageBytes::inline(b"unrelated")),
                )
                .unwrap(),
            );
            let mut expected = vec![
                crate::file::raw::storage(
                    b"",
                    1,
                    Some(StorageBytes::inline(b"one")),
                    crate::file::READ_BYTES,
                )
                .unwrap(),
            ];
            if later_merkle {
                native.push(
                    crate::close::tests::change(
                        crate::generation::KeyRef::Merkle(b""),
                        2,
                        Some(StorageBytes::inline(b"two")),
                    )
                    .unwrap(),
                );
                expected.push(
                    crate::file::raw::storage(
                        b"",
                        2,
                        Some(StorageBytes::inline(b"two")),
                        crate::file::READ_BYTES,
                    )
                    .unwrap(),
                );
            }
            crate::close::tests::segment_rows(&store, native).unwrap();
            let mut rows = Rows::new(
                Arc::clone(store.core()),
                &store.chain().genesis_hash(),
                Kind::Chain(crate::file::Chain::Merkle),
                1..=2,
                crate::file::READ_BYTES,
                crate::store::Hold::Work(store.core().lease(*(1..=2).start())),
            )
            .unwrap();
            let mut found = Vec::new();
            while let Some(required) = rows.required().unwrap() {
                found.extend(rows.read(required).unwrap().unwrap());
            }
            assert_eq!(found, expected, "later merkle {later_merkle}");
        }
    }

    /// A range merge replaces a cursor's segment between its pages; the next page re-seeks the
    /// replacement after the block the cursor reached.
    #[test]
    fn chronological_pages_reseek_after_a_range_merge_replaces_segments() {
        let directory = shukuzo_test_utils::directory::scratch();
        let store = crate::store::tests::open(
            directory.path(),
            &[shukuzo_test_support::spec::small_genesis()],
        );
        let prefix = [72_u8; 32];
        let kind = Kind::Storage(Storage::Changes(Entry::Main(Entry::of(&prefix).into_owned())));
        let mut changes = Vec::new();
        let mut expected = Vec::new();
        for block in 1_u32..=31 {
            let key = [prefix.as_slice(), &block.to_le_bytes()].concat();
            let value = [block as u8];
            changes.push(
                crate::close::tests::change(
                    crate::generation::KeyRef::Storage { child: None, key: &key },
                    block,
                    Some(StorageBytes::inline(&value)),
                )
                .unwrap(),
            );
            expected.push(
                crate::file::raw::storage(
                    &key,
                    block,
                    Some(StorageBytes::inline(&value)),
                    crate::file::READ_BYTES,
                )
                .unwrap(),
            );
        }
        crate::close::tests::segment_rows(&store, changes).unwrap();
        assert!(crate::close::tests::segment(&store, &kind, 1));
        let mut rows = Rows::new(
            Arc::clone(store.core()),
            &store.chain().genesis_hash(),
            kind.clone(),
            1..=31,
            crate::file::READ_BYTES,
            crate::store::Hold::Work(store.core().lease(*(1..=31).start())),
        )
        .unwrap();
        let required = rows.required().unwrap().unwrap();
        let mut found = rows.read(required).unwrap().unwrap();
        assert_eq!(found, expected[..1]);
        assert!(crate::store::tests::only_published(&store));
        // reason: the merge's Changes row takes the segment's catalogue key.
        crate::close::tests::snapshot(
            &store,
            kind.clone(),
            crate::file::Range::Changes(1..=31),
            expected.clone(),
        );
        assert!(!crate::close::tests::segment(&store, &kind, 1));
        while let Some(required) = rows.required().unwrap() {
            found.extend(rows.read(required).unwrap().unwrap());
            assert!(crate::store::tests::only_published(&store));
        }
        assert_eq!(found, expected);
    }

    #[test]
    fn chronological_pages_do_not_repeat_block_searches() {
        for (split, closed) in [(false, false), (true, false), (false, true), (true, true)] {
            let directory = shukuzo_test_utils::directory::scratch();
            let store = crate::store::tests::open_with_blocks_per_file(
                directory.path(),
                &[shukuzo_test_support::spec::small_genesis()],
                64,
            );
            let prefix = [71_u8; 32];
            let mut expected = Vec::new();
            let mut native = Vec::new();
            for block in 1_u32..=63 {
                let key = [prefix.as_slice(), &block.to_le_bytes()].concat();
                let value = [block as u8];
                native.push(
                    crate::close::tests::change(
                        crate::generation::KeyRef::Storage { child: None, key: &key },
                        block,
                        Some(StorageBytes::inline(&value)),
                    )
                    .unwrap(),
                );
                expected.push(
                    crate::file::raw::storage(
                        &key,
                        block,
                        Some(StorageBytes::inline(&value)),
                        crate::file::READ_BYTES,
                    )
                    .unwrap(),
                );
            }
            if closed {
                let kind =
                    Kind::Storage(Storage::Changes(Entry::Main(Entry::of(&prefix).into_owned())));
                for part in expected.chunks(if split { 32 } else { 64 }) {
                    let first = part.first().unwrap().block;
                    let last = part.last().unwrap().block;
                    let range = crate::file::Range::Changes(first..=last);
                    let mut output = tempfile::NamedTempFile::new_in(directory.path()).unwrap();
                    let claim = crate::tests::write_file(
                        output.as_file_mut(),
                        (&store, &kind, &range),
                        part,
                        256 << 20,
                    )
                    .unwrap();
                    let _ = std::fs::copy(
                        output.path(),
                        store.core().directory.join(claim.file.name()),
                    )
                    .unwrap();
                    let _files = store.core().files.write();
                    let write = store.core().db.begin_write().unwrap();
                    let mut publication = store.core().facts();
                    let record = crate::file::Record {
                        file: claim.file,
                        range,
                        crc: claim.footer_crc,
                        writes: crate::file::LogicalWrites::new(vec![(
                            Entry::Main(Entry::of(&prefix).into_owned()),
                            part.len() as u64,
                        )])
                        .unwrap(),
                    };
                    let _ = crate::store::tests::advance(&write, crate::store::FILES)
                        .unwrap()
                        .insert((kind.clone(), first), record.clone())
                        .unwrap();
                    publication.insert(store.core(), &(kind.clone(), first), &record).unwrap();
                    store.commit_flushed(write, publication).unwrap();
                }
            } else if split {
                for part in native.chunks(32) {
                    crate::close::tests::segment_rows(&store, part.to_vec()).unwrap();
                }
            } else {
                crate::close::tests::segment_rows(&store, native).unwrap();
            }
            let mut rows = Rows::new(
                Arc::clone(store.core()),
                &store.chain().genesis_hash(),
                Kind::Storage(Storage::Changes(Entry::Main(Entry::of(&prefix).into_owned()))),
                1..=63,
                crate::file::READ_BYTES,
                crate::store::Hold::Work(store.core().lease(*(1..=63).start())),
            )
            .unwrap();
            let mut found = Vec::new();
            let mut pages = 0;
            while let Some(required) = rows.required().unwrap() {
                if pages == 1 {
                    assert_eq!(rows.read(0).unwrap_err().kind(), crate::ErrorKind::Exhausted);
                }
                found.extend(rows.read(required).unwrap().unwrap());
                pages += 1;
                assert!(crate::store::tests::only_published(&store));
            }
            assert!(pages > 4, "the test must require repeated chronological pages");
            assert_eq!(found, expected);
            assert_eq!(
                rows.reads().map(|read| read.payloads).sum::<u64>(),
                if split { 2 } else { 1 },
                "each located native unit is decoded once across resumed store calls"
            );
        }
    }
}
