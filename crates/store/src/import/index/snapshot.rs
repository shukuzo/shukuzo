use core::cmp::Ordering;
use core::fmt::Write as _;
use core::iter;
use core::num::NonZero;
use core::ops::RangeInclusive;
use std::borrow::Cow;
use std::collections::{BTreeSet, BinaryHeap};
use std::io::{BufRead, BufReader, BufWriter, Read, Write as _};
use std::path::PathBuf;
use std::sync::Arc;

use either::Either;
use parity_scale_codec::{Compact, Decode as _};
use shukuzo_core::merkle::Entry;

use crate::file::raw::{self, Presence};
use crate::{Store, StoreError};
use shukuzo_core::memory::{Budget, Charge};

const IO_BUFFER: usize = 8 << 10;
/// Bytes that open a run term: the key length, the block and the presence flag.
const TERM_HEADER_BYTES: usize = 2 * size_of::<u32>() + size_of::<u8>();
const RUN_NAME_BYTES: usize = "terms-".len() + decimal_digits(usize::MAX) + ".run".len();

const DECIMAL_BASE: usize = 10;

const fn decimal_digits(mut value: usize) -> usize {
    let mut digits = 1;
    while value >= DECIMAL_BASE {
        value /= DECIMAL_BASE;
        digits += 1;
    }
    digits
}

pub(crate) struct Run {
    path: PathBuf,
    level: usize,
    _charge: Charge,
}

const _: () = assert!(
    size_of::<Run>() == size_of::<PathBuf>() + size_of::<usize>() + size_of::<Charge>(),
    "a run is its path, level and charge, with no padding",
);

pub(crate) struct Cursor {
    pin: crate::pin::Pin<'static>,
    blocks: RangeInclusive<u32>,
    allowance: usize,
    _charge: Charge,
}

impl Cursor {
    pub(crate) fn new(
        pin: crate::pin::Pin<'static>,
        blocks: RangeInclusive<u32>,
        budget: Option<&Arc<Budget>>,
    ) -> Result<(Self, usize), StoreError> {
        let charge = crate::import::charge(budget, size_of::<Self>())?;
        let (allowance, maximum) = Self::allowance(&pin, budget)?;
        Ok((Self { pin, blocks, allowance, _charge: charge }, maximum))
    }

    /// The page allowance of a cursor over `pin` and the file's largest row. A key-order page
    /// holds the file's key workspace beside its rows, which a file of long keys makes larger
    /// than the reader's own allowance.
    pub(crate) fn allowance(
        pin: &crate::pin::Pin<'_>,
        budget: Option<&Arc<Budget>>,
    ) -> Result<(usize, usize), StoreError> {
        let (bounds, bytes) = pin.row_bounds(budget)?;
        Ok((bounds.page.max(bounds.maximum).max(bytes), bounds.maximum))
    }
}

/// One snapshot-merge input: a kept file's cursor and whether it holds changes, or the finished
/// run source of an Index changes file this closing wrote, whose runs replay as changes within
/// the blocks after the previous snapshot.
#[expect(
    clippy::large_enum_variant,
    reason = "the merge holds its inputs in one vector, and a boxed cursor would add an allocation and an indirection per file it reads"
)]
pub(crate) enum Input {
    File { cursor: Cursor, change: bool },
    Runs { source: Arc<Runs>, blocks: RangeInclusive<u32> },
}

const _: () = assert!(
    size_of::<Input>() <= size_of::<Cursor>() + size_of::<usize>(),
    "a merge input is at most its cursor and one word of role",
);

/// One merge input as `file_terms` reads it: a cursor and its role, one spilled run of a source,
/// or a source's rows still in memory.
#[derive(Clone, Copy)]
enum Part<'source> {
    File { cursor: &'source Cursor, change: bool },
    Run { run: &'source Run, blocks: &'source RangeInclusive<u32> },
    Rows { rows: &'source [raw::Row], blocks: &'source RangeInclusive<u32> },
}

/// The merge inputs of `inputs` in order, each part of a run source counting as one.
fn parts(inputs: &[Input]) -> impl Iterator<Item = Part<'_>> {
    inputs.iter().flat_map(|input| match input {
        Input::File { cursor, change } => {
            Either::Left(iter::once(Part::File { cursor, change: *change }))
        }
        Input::Runs { source, blocks } => Either::Right(source.source.parts(blocks)),
    })
}

/// Sorted rows: the runs spilled to scratch, oldest first, then the newest rows, still in memory.
pub(crate) struct Sorted {
    runs: Vec<Run>,
    rows: Vec<raw::Row>,
}

impl Sorted {
    fn parts<'sorted>(
        &'sorted self,
        blocks: &'sorted RangeInclusive<u32>,
    ) -> impl Iterator<Item = Part<'sorted>> {
        let rows =
            if self.rows.is_empty() { None } else { Some(Part::Rows { rows: &self.rows, blocks }) };
        self.runs.iter().map(move |run| Part::Run { run, blocks }).chain(rows)
    }

    /// The sorted terms: the rows in memory as they are, or merged with the spilled runs.
    fn terms<'sorted>(
        &'sorted self,
        budget: Option<&Arc<Budget>>,
    ) -> Result<Box<dyn Iterator<Item = Result<Term<'sorted>, StoreError>> + 'sorted>, StoreError>
    {
        if self.runs.is_empty() {
            return Ok(Box::new(self.rows.iter().map(|row| Term::new(Cow::Borrowed(row), 0))));
        }
        let blocks = &(0..=u32::MAX);
        let count = self.runs.len() + usize::from(!self.rows.is_empty());
        let (terms, _) = merged(self.parts(blocks), count, budget)?;
        Ok(terms)
    }
}

pub(crate) enum Source {
    Runs(Sorted),
    Files { inputs: Vec<Input>, excluded: Arc<(BTreeSet<Entry>, Charge)> },
    MergedRuns(Vec<Run>),
}

pub(crate) struct Held<S> {
    source: S,
    _directory: Option<tempfile::TempDir>,
    charge: Charge,
    _lease: Arc<crate::store::Lease>,
    point: u32,
    maximum: usize,
}

pub(crate) type Snapshot = Held<Source>;
pub(crate) type Runs = Held<Sorted>;

impl<S> Held<S> {
    pub(crate) fn maximum(&self) -> usize {
        self.maximum
    }
}

/// One merge term: a row, whether it stores a value, and the input it came from.
struct Term<'row> {
    row: Cow<'row, raw::Row>,
    present: bool,
    source: usize,
}

impl<'row> Term<'row> {
    // plainstyle-allow(cow-position): a term keeps a row borrowed from a file or owned from a page
    fn new(row: Cow<'row, raw::Row>, source: usize) -> Result<Self, StoreError> {
        let present = crate::file::storage(row.payload())?.is_some();
        Ok(Self { row, present, source })
    }

    fn same_row(&self, other: &Self) -> bool {
        self.row.key() == other.row.key() && self.row.block == other.row.block
    }
}

impl PartialEq for Term<'_> {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other) == Ordering::Equal
    }
}

impl Eq for Term<'_> {}

/// The heap pops the smallest key and block first, and of equal rows the latest source.
impl Ord for Term<'_> {
    fn cmp(&self, other: &Self) -> Ordering {
        other
            .row
            .key()
            .cmp(self.row.key())
            .then_with(|| other.row.block.cmp(&self.row.block))
            .then_with(|| self.source.cmp(&other.source))
    }
}

impl PartialOrd for Term<'_> {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

pub(crate) struct IndexedRow {
    pub row: raw::Row,
    pub membership: bool,
}

/// Whether the rows of a snapshot include the keys that are removed at its point.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum Removals {
    Dropped,
    Included,
}

fn read_whole(input: &mut impl Read, output: &mut [u8]) -> Result<(), StoreError> {
    input.read_exact(output).map_err(StoreError::Read)?;
    Ok(())
}

fn write_run<'row>(
    directory: &std::path::Path,
    ordinal: usize,
    level: usize,
    rows: impl Iterator<Item = Result<Term<'row>, StoreError>>,
    budget: Option<&Arc<Budget>>,
) -> Result<Run, StoreError> {
    let path_bytes = directory
        .as_os_str()
        .len()
        .checked_add(1 + RUN_NAME_BYTES)
        .ok_or(StoreError::SizeOverflow)?;
    let mut charge = crate::import::charge(budget, RUN_NAME_BYTES + path_bytes)?;
    let mut name = String::with_capacity(RUN_NAME_BYTES);
    // reason: formatting into String cannot return fmt::Error; its complete capacity is charged above.
    write!(&mut name, "terms-{ordinal}.run").expect("formatting into a String cannot fail");
    let mut path = PathBuf::with_capacity(path_bytes);
    path.extend([directory, std::path::Path::new(&name)]);
    drop(name);
    charge.shrink(RUN_NAME_BYTES);
    let _buffer_guard = crate::import::charge(budget, IO_BUFFER)?;
    let mut output = BufWriter::with_capacity(
        IO_BUFFER,
        std::fs::File::create_new(&path).map_err(crate::error::access(&path))?,
    );
    for term in rows {
        let Term { row, present, source: _ } = term?;
        let key = row.key();
        let Ok(length) = u32::try_from(key.len()) else { return Err(StoreError::KeyTooLong) };
        output.write_all(&length.to_le_bytes()).map_err(StoreError::Write)?;
        output.write_all(&row.block.to_le_bytes()).map_err(StoreError::Write)?;
        output.write_all(&[u8::from(present)]).map_err(StoreError::Write)?;
        output.write_all(key).map_err(StoreError::Write)?;
        crate::probe::count(crate::probe::Site::TermBytesWritten, TERM_HEADER_BYTES + key.len());
    }
    output.flush().map_err(StoreError::Write)?;
    Ok(Run { path, level, _charge: charge })
}

fn read_run(path: &std::path::Path) -> Result<BufReader<std::fs::File>, StoreError> {
    Ok(BufReader::with_capacity(
        IO_BUFFER,
        std::fs::File::open(path).map_err(crate::error::access(path))?,
    ))
}

fn next_run<'row>(
    input: &mut impl BufRead,
    source: usize,
) -> Result<Option<Term<'row>>, StoreError> {
    let mut header = [0; TERM_HEADER_BYTES];
    let first = input.read(&mut header[..1]).map_err(StoreError::Read)?;
    match first {
        0 => return Ok(None),
        1 => read_whole(input, &mut header[1..])?,
        // reason: Read cannot return more than the one-byte slice supplied above.
        _ => unreachable!("one byte was requested"),
    }
    let [length0, length1, length2, length3, block0, block1, block2, block3, present] = header;
    let Ok(length) = usize::try_from(u32::from_le_bytes([length0, length1, length2, length3]))
    else {
        return Err(StoreError::KeyTooLong);
    };
    let block = u32::from_le_bytes([block0, block1, block2, block3]);
    let mut key = Vec::new();
    let Ok(()) = key.try_reserve_exact(length.saturating_add(raw::PRESENCE_BYTES)) else {
        return Err(StoreError::OutOfMemory);
    };
    key.resize(length, 0);
    read_whole(input, &mut key)?;
    let (present, presence) =
        if present == 0 { (false, Presence::Absent) } else { (true, Presence::Present) };
    Ok(Some(Term { row: Cow::Owned(raw::presence(key, block, presence)), present, source }))
}

/// Merged terms in key and block order.
type Terms<'row> = Box<dyn Iterator<Item = Result<Term<'row>, StoreError>> + 'row>;

/// The terms of `parts` in merge order, each row once, read through one leaf per part.
fn merged<'parts>(
    parts: impl Iterator<Item = Part<'parts>>,
    count: usize,
    budget: Option<&Arc<Budget>>,
) -> Result<(Terms<'parts>, Vec<bool>), StoreError> {
    let mut charge = crate::import::charge(budget, 0)?;
    let mut inputs = Vec::new();
    let mut changes = Vec::new();
    charge.reserve(&mut inputs, count)?;
    charge.reserve(&mut changes, count)?;
    for part in parts {
        let (leaf, change) = match part {
            Part::File { cursor, change } => {
                charge.grow(cursor.allowance)?;
                let rows = cursor.pin.scan_keys(cursor.allowance, cursor.blocks.clone(), None)?;
                let page = Vec::new().into_iter();
                (Leaf::File { rows, allowance: cursor.allowance, page }, change)
            }
            Part::Run { run, blocks } => {
                charge.grow(IO_BUFFER)?;
                (Leaf::Run { input: read_run(&run.path)?, blocks }, true)
            }
            Part::Rows { rows, blocks } => (Leaf::Rows { rows: rows.iter(), blocks }, true),
        };
        inputs.push(leaf);
        changes.push(change);
    }
    Ok((Box::new(merge(inputs, charge, Leaf::next)?), changes))
}

fn merged_runs<'row>(
    runs: &[Run],
    budget: Option<&Arc<Budget>>,
) -> Result<impl Iterator<Item = Result<Term<'row>, StoreError>>, StoreError> {
    let mut charge = crate::import::charge(budget, 0)?;
    let mut inputs = Vec::new();
    charge.reserve(&mut inputs, runs.len())?;
    for run in runs {
        charge.grow(IO_BUFFER)?;
        inputs.push(read_run(&run.path)?);
    }
    merge(inputs, charge, next_run)
}

fn merge<'row, T>(
    mut inputs: Vec<T>,
    mut charge: Charge,
    mut next: impl FnMut(&mut T, usize) -> Result<Option<Term<'row>>, StoreError>,
) -> Result<impl Iterator<Item = Result<Term<'row>, StoreError>>, StoreError> {
    let mut heap = BinaryHeap::new();
    charge.grow(inputs.len() * size_of::<Term<'_>>())?;
    heap.reserve(inputs.len());
    for (source, input) in inputs.iter_mut().enumerate() {
        if let Some(row) = next(input, source)? {
            heap.push(row);
        }
    }
    Ok(iter::from_fn(move || {
        let _charge_guard = &charge;
        let row = heap.pop()?;
        let input = inputs.get_mut(row.source).expect("a heap term's source indexes an input");
        match next(input, row.source) {
            Ok(Some(term)) => heap.push(term),
            Ok(None) => {}
            Err(error) => return Some(Err(error)),
        }
        while heap.peek().is_some_and(|peeked| peeked.same_row(&row)) {
            // reason: the heap predicate above establishes that this duplicate exists.
            let duplicate = heap.pop().expect("the peeked duplicate is still in the heap");
            let duplicate_input =
                inputs.get_mut(duplicate.source).expect("a heap term's source indexes an input");
            match next(duplicate_input, duplicate.source) {
                Ok(Some(term)) => heap.push(term),
                Ok(None) => {}
                Err(error) => return Some(Err(error)),
            }
        }
        Some(Ok(row))
    }))
}

/// Sorts `rows` by key and block, keeping of equal rows the last inserted. The stable sort's
/// buffer, at most one slot per row, is charged to `charge` while it sorts.
fn sort(rows: &mut Vec<raw::Row>, charge: &mut Charge) -> Result<(), StoreError> {
    let buffer = rows.len() * size_of::<raw::Row>();
    charge.grow(buffer)?;
    #[expect(
        clippy::disallowed_methods,
        reason = "of rows with one key and block the last pushed wins, so equal rows keep their order"
    )]
    rows.sort_by(|left, right| {
        left.key().cmp(right.key()).then_with(|| left.block.cmp(&right.block))
    });
    charge.shrink(buffer);
    rows.dedup_by(keep_later);
    Ok(())
}

/// Whether `later` repeats `earlier`'s key and block, moving the later row into `earlier`'s place.
fn keep_later(later: &mut raw::Row, earlier: &mut raw::Row) -> bool {
    let same = later.key() == earlier.key() && later.block == earlier.block;
    if same {
        core::mem::swap(later, earlier);
    }
    same
}

fn merge_level(
    runs: &mut Vec<Run>,
    level: usize,
    fan_in: usize,
    directory: &std::path::Path,
    next_run: &mut usize,
    budget: Option<&Arc<Budget>>,
) -> Result<bool, StoreError> {
    let Some(first) = runs.iter().position(|run| run.level == level) else { return Ok(false) };
    let count =
        runs.iter().skip(first).take_while(|run| run.level == level).take(fan_in + 1).count();
    if count <= fan_in {
        return Ok(false);
    }
    let next_level = level + usize::from(fan_in > 1);
    let group = runs.get(first..first + count).expect("the counted runs lie within the list");
    let replacement =
        write_run(directory, *next_run, next_level, merged_runs(group, budget)?, budget)?;
    *next_run += 1;
    for run in group {
        std::fs::remove_file(&run.path).map_err(crate::error::access(&run.path))?;
    }
    #[expect(
        clippy::disallowed_methods,
        reason = "the get above proved that first..first + count lies within the runs"
    )]
    drop(runs.splice(first..first + count, Some(replacement)));
    Ok(true)
}

fn finish_runs(
    mut runs: Vec<Run>,
    fan_in: usize,
    directory: &std::path::Path,
    next_run: &mut usize,
    charge: &mut Charge,
    budget: Option<&Arc<Budget>>,
) -> Result<Vec<Run>, StoreError> {
    let width = NonZero::<usize>::MIN.saturating_add(fan_in);
    while runs.len() > fan_in {
        let mut next = Vec::new();
        charge.reserve(&mut next, runs.len().div_ceil(width.get()))?;
        #[expect(
            clippy::disallowed_methods,
            reason = "the width is a NonZero, so chunks cannot panic"
        )]
        for group in runs.chunks(width.get()) {
            let level =
                group.iter().fold(0, |level, run| level.max(run.level)) + usize::from(fan_in > 1);
            next.push(write_run(directory, *next_run, level, merged_runs(group, budget)?, budget)?);
            *next_run += 1;
            for run in group {
                std::fs::remove_file(&run.path).map_err(crate::error::access(&run.path))?;
            }
        }
        let previous = runs.capacity() * size_of::<Run>();
        runs = next;
        charge.shrink(previous);
    }
    Ok(runs)
}

/// A scratch directory runs spill to, and how many runs one merge reads at once.
pub(crate) struct Scratch {
    /// The directory the run files are written in.
    pub directory: tempfile::TempDir,
    /// The most runs one merge pass reads.
    pub fan_in: usize,
}

impl Snapshot {
    #[expect(
        clippy::too_many_arguments,
        reason = "Scratch resources, point, budget, file lease, inputs, row bound, exclusions and existing admission are independent owners."
    )]
    pub(crate) fn merged(
        scratch: Scratch,
        point: u32,
        budget: Option<&Arc<Budget>>,
        lease: Arc<crate::store::Lease>,
        inputs: Vec<Input>,
        maximum: usize,
        excluded: Arc<(BTreeSet<Entry>, Charge)>,
        admitted: Charge,
    ) -> Result<Self, StoreError> {
        let Scratch { directory, fan_in } = scratch;
        let mut charge = crate::import::charge(budget, 0)?;
        charge.absorb(admitted);
        let mut next_run = 0;
        let count = parts(&inputs).count();
        let source = if count <= fan_in {
            Source::Files { inputs, excluded }
        } else {
            let mut runs = Vec::new();
            for first in (0..count).step_by(fan_in) {
                charge.reserve(&mut runs, 1)?;
                runs.push(write_run(
                    directory.path(),
                    next_run,
                    0,
                    file_terms(
                        parts(&inputs).skip(first).take(fan_in),
                        fan_in.min(count - first),
                        &excluded.0,
                        budget,
                        None,
                    )?,
                    budget,
                )?);
                next_run += 1;
            }
            Source::MergedRuns(finish_runs(
                runs,
                fan_in,
                directory.path(),
                &mut next_run,
                &mut charge,
                budget,
            )?)
        };
        Ok(Self { source, _directory: Some(directory), charge, _lease: lease, point, maximum })
    }

    pub(crate) fn indexed_rows<'snapshot>(
        &'snapshot self,
        allowance: usize,
        active: Option<&'snapshot dyn Fn() -> bool>,
        removals: Removals,
    ) -> Result<Box<dyn Iterator<Item = Result<IndexedRow, StoreError>> + 'snapshot>, StoreError>
    {
        let budget = self.charge.budget();
        let (rows, point): (Box<dyn Iterator<Item = Result<Term<'_>, StoreError>> + '_>, _) =
            match &self.source {
                Source::Runs(sorted) => (sorted.terms(budget)?, None),
                Source::MergedRuns(runs) => {
                    (Box::new(merged_runs(runs, budget)?), Some(self.point))
                }
                Source::Files { inputs, excluded } => (
                    file_terms(parts(inputs), parts(inputs).count(), &excluded.0, budget, active)?,
                    Some(self.point),
                ),
            };
        Ok(terms_to_rows(rows, point, allowance, active, removals))
    }
}

/// Sorts rows in memory up to its byte limit, spilling each full batch as one sorted run, and
/// keeps the last rows in memory when it finishes.
pub(crate) struct RunBuilder {
    rows: Vec<raw::Row>,
    bytes: usize,
    limit: usize,
    runs: Vec<Run>,
    refusal: Option<StoreError>,
    /// Where full batches spill and how many runs one merge reads; none for a builder that
    /// never spills.
    scratch: Option<Scratch>,
    charge: Charge,
    lease: Arc<crate::store::Lease>,
    point: u32,
    maximum: usize,
    next_run: usize,
}

impl RunBuilder {
    /// A builder that spills to the store's pending directory past `BATCH_BYTES`.
    pub(crate) fn new(
        store: &Store,
        point: u32,
        budget: Option<&Arc<Budget>>,
        lease: Arc<crate::store::Lease>,
    ) -> Result<Self, StoreError> {
        let scratch = Scratch { directory: store.pending()?, fan_in: store.core().scratch_fan_in };
        Self::new_in(scratch, point, budget, lease)
    }

    pub(crate) fn new_in(
        scratch: Scratch,
        point: u32,
        budget: Option<&Arc<Budget>>,
        lease: Arc<crate::store::Lease>,
    ) -> Result<Self, StoreError> {
        let mut builder = Self::in_memory(point, budget, lease)?;
        builder.scratch = Some(scratch);
        builder.limit = crate::import::BATCH_BYTES;
        Ok(builder)
    }

    /// A builder that never spills: `budget` bounds what it holds.
    pub(crate) fn in_memory(
        point: u32,
        budget: Option<&Arc<Budget>>,
        lease: Arc<crate::store::Lease>,
    ) -> Result<Self, StoreError> {
        Ok(Self {
            rows: Vec::new(),
            bytes: 0,
            limit: usize::MAX,
            runs: Vec::new(),
            refusal: None,
            scratch: None,
            charge: crate::import::charge(budget, 0)?,
            lease,
            point,
            maximum: 0,
            next_run: 0,
        })
    }

    pub(crate) const fn point(&self) -> u32 {
        self.point
    }

    pub(crate) fn refuse(&mut self, error: StoreError) {
        if self.refusal.is_none() {
            self.refusal = Some(error);
            let held = self.charge.bytes();
            self.rows = Vec::new();
            self.bytes = 0;
            self.charge.shrink(held);
        }
    }

    pub(crate) const fn refused(&self) -> bool {
        self.refusal.is_some()
    }

    /// Adds one row; of rows with one key and block, the last added wins.
    pub(crate) fn push(&mut self, row: raw::Row) -> Result<(), StoreError> {
        if self.refused() {
            return Ok(());
        }
        let size = row.key().len().checked_add(16).ok_or(StoreError::SizeOverflow)?;
        self.maximum = self.maximum.max(size);
        let bytes = row.capacity();
        let held = bytes.checked_add(size_of::<raw::Row>()).ok_or(StoreError::SizeOverflow)?;
        if held > self.limit.saturating_sub(self.bytes) && !self.rows.is_empty() {
            self.spill()?;
        }
        if self.rows.len() == self.rows.capacity() {
            let additional = self.rows.len().max(64);
            self.charge.reserve(&mut self.rows, additional)?;
        }
        self.charge.grow(bytes)?;
        self.rows.push(row);
        self.bytes += held;
        Ok(())
    }

    pub(crate) fn extend(&mut self, rows: Vec<raw::Row>) -> Result<(), StoreError> {
        for row in rows {
            self.push(row)?;
        }
        Ok(())
    }

    /// Writes the rows in memory as one sorted run, then merges any level that grew past the
    /// fan-in.
    fn spill(&mut self) -> Result<(), StoreError> {
        let Some(Scratch { directory, fan_in }) = &self.scratch else { return Ok(()) };
        let budget = self.charge.budget().cloned();
        let budget = budget.as_ref();
        let mut rows = core::mem::take(&mut self.rows);
        sort(&mut rows, &mut self.charge)?;
        self.charge.reserve(&mut self.runs, 1)?;
        let terms = rows.iter().map(|row| Term::new(Cow::Borrowed(row), 0));
        let run = write_run(directory.path(), self.next_run, 0, terms, budget)?;
        let held = rows.iter().map(raw::Row::capacity).sum::<usize>()
            + rows.capacity() * size_of::<raw::Row>();
        drop(rows);
        self.charge.shrink(held.min(self.charge.bytes()));
        self.bytes = 0;
        self.next_run += 1;
        self.runs.push(run);
        let mut level = 0;
        while merge_level(
            &mut self.runs,
            level,
            *fan_in,
            directory.path(),
            &mut self.next_run,
            budget,
        )? {
            level += 1;
        }
        Ok(())
    }

    pub(crate) fn finish(mut self) -> Result<Runs, StoreError> {
        if let Some(error) = self.refusal.take() {
            return Err(error);
        }
        sort(&mut self.rows, &mut self.charge)?;
        let runs = match &self.scratch {
            Some(Scratch { directory, fan_in }) => {
                let budget = self.charge.budget().cloned();
                finish_runs(
                    self.runs,
                    *fan_in,
                    directory.path(),
                    &mut self.next_run,
                    &mut self.charge,
                    budget.as_ref(),
                )?
            }
            None => self.runs,
        };
        Ok(Held {
            source: Sorted { runs, rows: self.rows },
            _directory: self.scratch.map(|scratch| scratch.directory),
            charge: self.charge,
            _lease: self.lease,
            point: self.point,
            maximum: self.maximum,
        })
    }
}

impl Runs {
    pub(crate) fn indexed_rows<'runs>(
        &'runs self,
        allowance: usize,
        active: Option<&'runs dyn Fn() -> bool>,
    ) -> Result<Box<dyn Iterator<Item = Result<IndexedRow, StoreError>> + 'runs>, StoreError> {
        Ok(terms_to_rows(
            self.source.terms(self.charge.budget())?,
            None,
            allowance,
            active,
            Removals::Included,
        ))
    }

    /// The sorted rows still in memory, every row when nothing spilled.
    pub(crate) fn rows(&self) -> &[raw::Row] {
        &self.source.rows
    }
}

impl From<Runs> for Snapshot {
    fn from(runs: Runs) -> Self {
        let Held { source, _directory: directory, charge, _lease: lease, point, maximum } = runs;
        Self {
            source: Source::Runs(source),
            _directory: directory,
            charge,
            _lease: lease,
            point,
            maximum,
        }
    }
}

fn terms_to_rows<'rows>(
    rows: Box<dyn Iterator<Item = Result<Term<'rows>, StoreError>> + 'rows>,
    point: Option<u32>,
    allowance: usize,
    active: Option<&'rows dyn Fn() -> bool>,
    removals: Removals,
) -> Box<dyn Iterator<Item = Result<IndexedRow, StoreError>> + 'rows> {
    let mut rows = rows.peekable();
    Box::new(iter::from_fn(move || {
        loop {
            if active.is_some_and(|active| !active()) {
                return Some(Err(StoreError::QueryClosed));
            }
            let next = rows.next()?;
            let term = match next {
                Ok(term) => term,
                Err(error) => return Some(Err(error)),
            };
            let term = match point {
                Some(_) => match settled(&mut rows, term, removals) {
                    Ok(Some(term)) => term,
                    Ok(None) => continue,
                    Err(error) => return Some(Err(error)),
                },
                None => term,
            };
            let Term { row, present, source: _ } = term;
            if row.bytes() > allowance {
                return Some(Err(StoreError::InsufficientMemory));
            }
            let mut row = row.into_owned();
            if let Some(point) = point {
                row.block = point;
            }
            return Some(Ok(IndexedRow { row, membership: present }));
        }
    }))
}

/// The last term of `row`'s key, or `None` for a removal that is not wanted.
fn settled<'row, I: Iterator<Item = Result<Term<'row>, StoreError>>>(
    rows: &mut iter::Peekable<I>,
    mut row: Term<'row>,
    removals: Removals,
) -> Result<Option<Term<'row>>, StoreError> {
    while let Some(next) =
        rows.next_if(|next| next.as_ref().is_ok_and(|next| next.row.key() == row.row.key()))
    {
        row = next?;
    }
    if !row.present && removals == Removals::Dropped {
        return Ok(None);
    }
    Ok(Some(row))
}

/// Whether a change of a merge input is kept: it is dropped when its entry is the extrinsics or
/// excluded.
fn change_kept(
    row: &Term<'_>,
    excluded: &BTreeSet<Entry>,
    budget: Option<&Arc<Budget>>,
) -> Result<bool, StoreError> {
    let (entry, _entry_guard) = entry(row.row.key(), budget)?;
    Ok(entry != Entry::Extrinsics && !excluded.contains(&entry))
}

fn file_terms<'call, 'parts: 'call>(
    parts: impl Iterator<Item = Part<'parts>>,
    count: usize,
    excluded: &'call BTreeSet<Entry>,
    budget: Option<&Arc<Budget>>,
    active: Option<&'call dyn Fn() -> bool>,
) -> Result<Box<dyn Iterator<Item = Result<Term<'parts>, StoreError>> + 'call>, StoreError> {
    let (mut rows, changes) = merged(parts, count, budget)?;
    let budget = budget.cloned();
    Ok(Box::new(iter::from_fn(move || {
        loop {
            if active.is_some_and(|active| !active()) {
                return Some(Err(StoreError::QueryClosed));
            }
            let next = rows.next()?;
            let row = match next {
                Ok(row) => row,
                Err(error) => return Some(Err(error)),
            };
            let changed = *changes.get(row.source).expect("a term's source indexes a part");
            let kept =
                if changed { change_kept(&row, excluded, budget.as_ref()) } else { Ok(true) };
            match kept {
                Ok(true) => return Some(Ok(row)),
                Ok(false) => {}
                Err(error) => return Some(Err(error)),
            }
        }
    })))
}

fn entry(mut input: &[u8], budget: Option<&Arc<Budget>>) -> Result<(Entry, Charge), StoreError> {
    fn bytes(input: &mut &[u8]) -> Result<(), StoreError> {
        let Ok(length) = usize::try_from(Compact::<u32>::decode(input)?.0) else {
            return Err(StoreError::KeyTooLong);
        };
        let Some(rest) = input.get(length..) else {
            return Err(StoreError::from(parity_scale_codec::Error::from(
                "not enough index key bytes",
            )));
        };
        *input = rest;
        Ok(())
    }

    bytes(&mut input)?;
    let mut charge = crate::import::charge(budget, 0)?;
    let entry = shukuzo_core::scale::decode_prefix_with(
        &mut input,
        |bytes| charge.grow(bytes).map_err(StoreError::from),
        crate::error::scale,
    )?;
    bytes(&mut input)?;
    if !input.is_empty() {
        return Err(StoreError::from(parity_scale_codec::Error::from("trailing index key bytes")));
    }
    Ok((entry, charge))
}

/// One merge input's reader: a kept file's rows with its current page, one spilled run with the
/// blocks it contributes, or rows still in memory with the blocks they contribute.
#[expect(
    clippy::large_enum_variant,
    reason = "a merge holds at most the fan-in of inputs inline; boxing adds an allocation per kept-file input"
)]
enum Leaf<'file> {
    File {
        rows: raw::paged::rows::KeyRows<'file>,
        allowance: usize,
        page: std::vec::IntoIter<raw::Row>,
    },
    Run {
        input: BufReader<std::fs::File>,
        blocks: &'file RangeInclusive<u32>,
    },
    Rows {
        rows: core::slice::Iter<'file, raw::Row>,
        blocks: &'file RangeInclusive<u32>,
    },
}

impl<'file> Leaf<'file> {
    fn next(&mut self, source: usize) -> Result<Option<Term<'file>>, StoreError> {
        match self {
            Leaf::File { rows, allowance, page } => {
                if page.len() == 0 {
                    *page = Vec::new().into_iter();
                    if let Some(read) = rows.read(*allowance)? {
                        *page = read.into_iter();
                    }
                }
                page.next().map(|row| Term::new(Cow::Owned(row), source)).transpose()
            }
            Leaf::Run { input, blocks } => loop {
                match next_run(input, source)? {
                    Some(term) if !blocks.contains(&term.row.block) => {}
                    term => return Ok(term),
                }
            },
            Leaf::Rows { rows, blocks } => rows
                .find(|row| blocks.contains(&row.block))
                .map(|row| Term::new(Cow::Borrowed(row), source))
                .transpose(),
        }
    }
}

#[derive(Clone, Copy)]
pub(crate) enum Rows<'rows> {
    #[cfg(test)]
    Slice(&'rows [crate::import::Row]),
    Snapshot {
        snapshot: &'rows Snapshot,
        active: Option<&'rows dyn Fn() -> bool>,
    },
    Runs {
        runs: &'rows Runs,
        active: Option<&'rows dyn Fn() -> bool>,
    },
}

impl<'rows> Rows<'rows> {
    pub(crate) fn native(
        self,
        allowance: usize,
    ) -> Result<Box<dyn Iterator<Item = Result<raw::Row, StoreError>> + 'rows>, StoreError> {
        match self {
            #[cfg(test)]
            Self::Slice(rows) => {
                Ok(Box::new(rows.iter().map(move |crate::import::Row { key, block, value }| {
                    raw::storage(
                        key,
                        *block,
                        value.as_ref().map(shukuzo_core::merkle::StorageBytes::as_slice),
                        allowance,
                    )
                })))
            }
            Self::Snapshot { snapshot, active } => {
                let rows = snapshot.indexed_rows(allowance, active, Removals::Dropped)?;
                Ok(Box::new(rows.map(|row| row.map(|row| row.row))))
            }
            Self::Runs { runs, active } => {
                let rows = runs.indexed_rows(allowance, active)?;
                Ok(Box::new(rows.map(|row| row.map(|row| row.row))))
            }
        }
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use crate::import::Row;
    use shukuzo_core::merkle;
    /// The allocation sizes the Index tests count.
    pub(crate) mod sizes {
        use crate::import::index::snapshot;

        pub(crate) const IO_BUFFER: usize = snapshot::IO_BUFFER;
    }

    use core::cell::Cell;
    use core::sync::atomic;

    use scale_info::TypeInfo as _;

    use super::*;

    // plainstyle-allow(imports): only the tests call `encode`; the file's own declaration of this crate has no use for the trait.
    use parity_scale_codec::Encode as _;
    // plainstyle-allow(imports): only the tests read the batch size; the file's own declaration of this module has no use for it.
    use crate::import::BATCH_BYTES;

    impl<S> Held<S> {
        pub(crate) fn charge(&self) -> &Charge {
            &self.charge
        }

        pub(crate) fn directory(&self) -> &tempfile::TempDir {
            self._directory.as_ref().expect("a builder with scratch keeps its directory")
        }
    }

    impl Snapshot {
        /// The bytes a sorted snapshot holds: its run descriptors and the rows kept in memory.
        pub(crate) fn held(&self) -> usize {
            let Source::Runs(sorted) = &self.source else { panic!("a sorted snapshot") };
            sorted.runs.capacity() * size_of::<Run>()
                + sorted.rows.capacity() * size_of::<raw::Row>()
                + sorted.rows.iter().map(raw::Row::capacity).sum::<usize>()
        }
    }

    impl RunBuilder {
        /// Adds `rows` and spills them as one run, as a full batch does.
        fn batch(&mut self, rows: &[raw::Row]) -> Result<(), StoreError> {
            for row in rows {
                self.push(row.clone())?;
            }
            self.spill()
        }
    }

    fn key(key: &[u8], block: u32) -> raw::Row {
        raw::presence(key.to_vec(), block, Presence::Present)
    }

    impl Snapshot {
        pub(crate) fn from_rows(
            store: &Store,
            point: u32,
            rows: &[Row],
            budget: &Arc<Budget>,
        ) -> Result<Self, StoreError> {
            let lease = {
                let _files_guard = store.core().files.read();
                store.core().lease(point)
            };
            let mut ordered = RunBuilder::new(store, point, Some(budget), Arc::new(lease))?;
            for row in rows {
                ordered.push(raw::presence(row.key.clone(), point, Presence::Present))?;
            }
            ordered.finish().map(Self::from)
        }
    }

    /// A snapshot merging `files` kept files, its runs merged `fan_in` at a time.
    fn merged_files(store: &Store, budget: &Arc<Budget>, files: u8, fan_in: usize) -> Snapshot {
        let entry = Entry::Index(scale_info::Path { segments: vec!["generated".into()] });
        let kind = crate::file::Kind::Storage(crate::file::Storage::Changes(entry));
        let mut inputs = Vec::new();
        let mut admitted = budget.charge(0).unwrap();
        let mut maximum = 0;
        for number in 0..files {
            let term = |member| {
                (vec![member], Entry::Main(Entry::of(&[7; 32]).into_owned()), vec![0_u8]).encode()
            };
            let mut rows = vec![
                raw::storage(
                    &term(1),
                    1,
                    (number % 2 == 0).then_some(merkle::StorageBytes::inline(&[])),
                    BATCH_BYTES,
                )
                .unwrap(),
                raw::storage(
                    &term(number + 10),
                    1,
                    Some(merkle::StorageBytes::inline(&[])),
                    BATCH_BYTES,
                )
                .unwrap(),
                raw::storage(
                    &term(2),
                    if number == 0 { 3 } else { 2 },
                    (number == 0).then_some(merkle::StorageBytes::inline(&[])),
                    BATCH_BYTES,
                )
                .unwrap(),
                raw::storage(
                    &term(3),
                    1,
                    (number % 2 == 1).then_some(merkle::StorageBytes::inline(&[])),
                    BATCH_BYTES,
                )
                .unwrap(),
                raw::storage(
                    &(vec![number], Entry::Extrinsics, vec![0_u8]).encode(),
                    1,
                    Some(merkle::StorageBytes::inline(&[])),
                    BATCH_BYTES,
                )
                .unwrap(),
            ];
            rows.sort_by(|left, right| {
                left.key().cmp(right.key()).then_with(|| left.block.cmp(&right.block))
            });
            let record = crate::close::tests::native_record(
                store,
                &kind,
                crate::file::Range::Changes(1..=3),
                rows,
            );
            store.core().checked.lock().insert(&record.file.hash());
            let pin = crate::pin::open_row(
                store.core(),
                &store.chain().genesis_hash(),
                &kind,
                1,
                &record,
            )
            .unwrap();
            let (cursor, bytes) = Cursor::new(pin, 1..=3, Some(budget)).unwrap();
            maximum = maximum.max(bytes);
            admitted.reserve(&mut inputs, 1).unwrap();
            inputs.push(Input::File { cursor, change: true });
        }
        let lease = Arc::new({
            let _files = store.core().files.read();
            store.core().lease(1)
        });
        Snapshot::merged(
            Scratch { directory: store.pending().unwrap(), fan_in },
            9,
            Some(budget),
            lease,
            inputs,
            maximum,
            crate::import::index::occurrence_exclusions(&[], 9, Some(budget)).unwrap(),
            admitted,
        )
        .unwrap()
    }

    fn expected_merged_files(files: u8) -> Vec<raw::Row> {
        let last = files - 1;
        let mut expected = [1_u8, 2, 3]
            .into_iter()
            .chain(10..10 + files)
            .map(|member| {
                let key = (vec![member], Entry::Main(Entry::of(&[7; 32]).into_owned()), vec![0_u8])
                    .encode();
                let present = match member {
                    1 => last.is_multiple_of(2),
                    3 => !last.is_multiple_of(2),
                    _ => true,
                };
                raw::storage(
                    &key,
                    9,
                    if present { Some(merkle::StorageBytes::inline(&[])) } else { None },
                    BATCH_BYTES,
                )
                .unwrap()
            })
            .collect::<Vec<_>>();
        expected.sort_by(|left, right| left.key().cmp(right.key()));
        expected
    }

    #[test]
    fn file_snapshot_sizes_its_cursor_from_native_rows() {
        // The suffix's final allocation differs from the larger member's growth steps.
        const SUFFIX_BYTES: usize = 31 << 10;
        let directory = shukuzo_test_utils::directory::scratch();
        let store = crate::store::tests::open(
            directory.path(),
            &[shukuzo_test_support::spec::small_genesis()],
        );
        let entry = Entry::Index(scale_info::Path { segments: vec!["generated".into()] });
        let kind = crate::file::Kind::Storage(crate::file::Storage::Snapshot(entry));
        let key = (
            vec![7_u8; crate::file::READ_BYTES],
            Entry::Main(Entry::of(&[7; 32]).into_owned()),
            vec![0_u8; SUFFIX_BYTES],
        )
            .encode();
        let expected =
            raw::storage(&key, 1, Some(merkle::StorageBytes::inline(&[])), BATCH_BYTES).unwrap();
        let record = crate::close::tests::native_record(
            &store,
            &kind,
            crate::file::Range::Snapshot(1),
            vec![expected],
        );
        store.core().checked.lock().insert(&record.file.hash());
        let pin =
            crate::pin::open_row(store.core(), &store.chain().genesis_hash(), &kind, 1, &record)
                .unwrap();
        let (cursor, _) = Cursor::new(pin, 1..=1, None).unwrap();
        let excluded = Default::default();
        for changes in [false, true] {
            let mut rows = file_terms(
                iter::once(Part::File { cursor: &cursor, change: changes }),
                1,
                &excluded,
                None,
                None,
            )
            .unwrap();
            let (actual, allocated) =
                crate::tests::allocations_of_each([crate::file::READ_BYTES, SUFFIX_BYTES], || {
                    rows.next().unwrap().unwrap()
                });
            assert_eq!(allocated, [0, 0]);
            assert_eq!(actual.row.key(), key);
            assert!(actual.present);
            assert!(rows.next().is_none());
        }
    }

    #[test]
    fn finished_run_input_owns_its_sources() {
        let directory = shukuzo_test_utils::directory::scratch();
        let store = crate::store::tests::open(
            directory.path(),
            &[shukuzo_test_support::spec::small_genesis()],
        );
        let budget = Arc::new(Budget::new(1 << 20).unwrap());
        let key = (vec![1_u8], Entry::Main(Entry::of(&[7; 32]).into_owned()), vec![2_u8]).encode();
        let mut builder =
            RunBuilder::new(&store, 1, Some(&budget), Arc::new(store.core().lease(1))).unwrap();
        builder
            .batch(&[
                raw::storage(&key, 1, None, BATCH_BYTES).unwrap(),
                raw::storage(&key, 2, Some(merkle::StorageBytes::inline(&[])), BATCH_BYTES)
                    .unwrap(),
            ])
            .unwrap();
        let source: Arc<Runs> = Arc::new(builder.finish().unwrap());
        let weak = Arc::downgrade(&source);
        let path = source.directory().path().to_path_buf();
        let inputs = [Input::Runs { source: Arc::clone(&source), blocks: 1..=2 }];
        drop(source);
        assert!(weak.upgrade().is_some());
        assert!(path.exists());
        assert!(budget.remaining() < budget.limit());
        let excluded = Default::default();
        let rows = file_terms(parts(&inputs), 1, &excluded, Some(&budget), None)
            .unwrap()
            .map(|term| {
                let term = term.unwrap();
                (term.row.key().to_vec(), term.row.block, term.present)
            })
            .collect::<Vec<_>>();
        assert_eq!(rows, [(key.clone(), 1, false), (key, 2, true)]);
        drop(inputs);
        assert!(weak.upgrade().is_none());
        assert!(!path.exists());
        assert_eq!(budget.remaining(), budget.limit());
    }

    #[test]
    fn merged_membership_refuses_malformed_term_keys() {
        let directory = shukuzo_test_utils::directory::scratch();
        let store = crate::store::tests::open(
            directory.path(),
            &[shukuzo_test_support::spec::small_genesis()],
        );
        let member = vec![7_u8; 3];
        let suffix = vec![9_u8; 5];
        let key = (&member, Entry::Main(Entry::of(&[7; 32]).into_owned()), &suffix).encode();
        let mut invalid_entry = key.clone();
        invalid_entry[member.encoded_size()] = 6;
        let trailing = [key.as_slice(), &[0]].concat();
        for (key, valid) in [
            (key.clone(), true),
            (Compact(1000_u32).encode(), false),
            (invalid_entry, false),
            (key[..member.encoded_size() + 5].to_vec(), false),
            (key[..key.len() - suffix.encoded_size()].to_vec(), false),
            (key[..key.len() - 1].to_vec(), false),
            (trailing, false),
        ] {
            let mut ordered =
                RunBuilder::new(&store, 1, None, Arc::new(store.core().lease(1))).unwrap();
            ordered
                .batch(&[raw::storage(
                    &key,
                    1,
                    Some(merkle::StorageBytes::inline(&[])),
                    BATCH_BYTES,
                )
                .unwrap()])
                .unwrap();
            let ordered = ordered.finish().unwrap();
            let input = [Input::Runs { source: Arc::new(ordered), blocks: 1..=1 }];
            let excluded = Default::default();
            let mut rows = file_terms(parts(&input), 1, &excluded, None, None).unwrap();
            match rows.next().unwrap() {
                Ok(term) => {
                    assert!(valid);
                    assert_eq!(term.row.key(), key);
                    assert!(rows.next().is_none());
                }
                Err(error) => {
                    assert!(!valid);
                    assert_eq!(error.kind(), crate::ErrorKind::Source);
                }
            }
        }
    }

    #[test]
    fn decoded_term_entry_keeps_its_allocation_charge() {
        const BYTES: usize = 31 << 10;
        let expected = Entry::Child(vec![7; BYTES].into());
        let key = (b"member".as_slice(), &expected, b"suffix".as_slice()).encode();
        let budget = Arc::new(Budget::new(BYTES).unwrap());
        let (decoded, charge) = entry(&key, Some(&budget)).unwrap();
        assert_eq!(decoded, expected);
        assert_eq!(charge.bytes(), BYTES);
        assert_eq!(budget.remaining(), 0);
        drop((decoded, charge));
        assert_eq!(budget.remaining(), BYTES);

        let refused = Arc::new(Budget::new(1).unwrap());
        let (result, copies) = crate::tests::allocations_of(BYTES, || entry(&key, Some(&refused)));
        assert!(matches!(result, Err(error) if error.kind() == crate::ErrorKind::Exhausted));
        assert_eq!(copies, 0);
        assert_eq!(refused.remaining(), 1);

        let result = entry(&key[..key.len() - 1], Some(&budget));
        assert!(matches!(result, Err(error) if error.kind() == crate::ErrorKind::Source));
        assert_eq!(budget.remaining(), BYTES);
    }

    #[test]
    fn merged_files_repartition_above_fan_in() {
        let directory = shukuzo_test_utils::directory::scratch();
        let store = crate::store::tests::open(
            directory.path(),
            &[shukuzo_test_support::spec::small_genesis()],
        );
        let budget = Arc::new(Budget::new(64 << 20).unwrap());
        let snapshot = merged_files(&store, &budget, 9, 2);
        let actual = snapshot
            .indexed_rows(BATCH_BYTES, None, Removals::Included)
            .unwrap()
            .map(|row| row.map(|row| row.row))
            .collect::<Result<Vec<_>, _>>()
            .unwrap();
        assert_eq!(actual, expected_merged_files(9));
        assert_eq!(crate::close::snapshot::live_members(&snapshot).unwrap(), 11);
    }

    #[test]
    fn merged_files_finish_bounds_replay() {
        let directory = shukuzo_test_utils::directory::scratch();
        let store = crate::store::tests::open(
            directory.path(),
            &[shukuzo_test_support::spec::small_genesis()],
        );
        let budget = Arc::new(Budget::new(64 << 20).unwrap());
        let snapshot = merged_files(&store, &budget, 26, 2);
        assert!(matches!(
            &snapshot.source,
            Source::MergedRuns(runs) if runs.len() <= 2
        ));
        let actual = snapshot
            .indexed_rows(BATCH_BYTES, None, Removals::Included)
            .unwrap()
            .map(|row| row.map(|row| row.row))
            .collect::<Result<Vec<_>, _>>()
            .unwrap();
        assert_eq!(actual, expected_merged_files(26));
    }

    #[test]
    fn changes_ordering_preserves_each_block_and_presence() {
        let directory = shukuzo_test_utils::directory::scratch();
        let store = crate::store::tests::open(
            directory.path(),
            &[shukuzo_test_support::spec::small_genesis()],
        );
        let budget = Arc::new(Budget::new(64 << 20).unwrap());
        let lease = {
            let _files = store.core().files.read();
            store.core().lease(0)
        };
        let mut ordered = RunBuilder::new(&store, 11, Some(&budget), Arc::new(lease)).unwrap();
        ordered.scratch.as_mut().unwrap().fan_in = 1;
        let term = |value: u8| (vec![value], Entry::Extrinsics, vec![0_u8]).encode();
        let row = |value, block, present: bool| {
            raw::storage(
                &term(value),
                block,
                if present { Some(merkle::StorageBytes::inline(&[])) } else { None },
                BATCH_BYTES,
            )
            .unwrap()
        };
        let expected =
            vec![row(1, 11, false), row(1, 12, true), row(2, 11, true), row(2, 13, false)];
        ordered.batch(&[expected[3].clone(), expected[1].clone()]).unwrap();
        ordered.batch(&[expected[2].clone(), expected[0].clone(), expected[1].clone()]).unwrap();
        assert!(ordered.runs.len() <= 1);
        let ordered = ordered.finish().unwrap();
        let actual = ordered
            .indexed_rows(BATCH_BYTES, None)
            .unwrap()
            .map(|row| row.map(|row| row.row))
            .collect::<Result<Vec<_>, _>>()
            .unwrap();
        assert_eq!(actual, expected);
        let active = Cell::new(true);
        let requested = || active.get();
        let mut rows =
            Rows::Runs { runs: &ordered, active: Some(&requested) }.native(BATCH_BYTES).unwrap();
        assert_eq!(rows.next().unwrap().unwrap(), expected[0]);
        active.set(false);
        let error = rows
            .next()
            .unwrap()
            .expect_err("cancelled Index output must refuse before another row is copied");
        assert_eq!(error.kind(), crate::ErrorKind::Request);
    }

    #[test]
    fn snapshot_scratch_has_no_database_or_sync() {
        let directory = shukuzo_test_utils::directory::scratch();
        let store = crate::store::tests::open(
            directory.path(),
            &[shukuzo_test_support::spec::small_genesis()],
        );
        let budget = Arc::new(Budget::new(64 << 20).unwrap());
        let lease = {
            let _files = store.core().files.read();
            store.core().lease(0)
        };
        let syncs = Arc::new(atomic::AtomicUsize::new(0));
        let observed = Arc::clone(&syncs);
        let observing = crate::sync::testing::observe(
            directory.path(),
            Arc::new(move |_, path, _| {
                if path.ends_with("terms.redb")
                    || path.extension() == Some(std::ffi::OsStr::new("run"))
                {
                    let _ = observed.fetch_add(1, atomic::Ordering::Relaxed);
                }
            }),
        );
        let mut snapshot = RunBuilder::new(&store, 11, Some(&budget), Arc::new(lease)).unwrap();
        snapshot.batch(&[key(&[1], 11)]).unwrap();
        let snapshot = snapshot.finish().unwrap();
        drop(observing);
        assert_eq!(syncs.load(atomic::Ordering::Relaxed), 0);
        assert!(!snapshot.directory().path().join("terms.redb").exists());
    }

    #[test]
    fn run_builder_rewrites_rows_logarithmically() {
        const BATCHES: usize = 64;
        const KEY_BYTES: usize = size_of::<u8>();
        const TERM_BYTES: usize = 2 * size_of::<u32>() + size_of::<bool>() + KEY_BYTES;
        let directory = shukuzo_test_utils::directory::scratch();
        let store = crate::store::tests::open(
            directory.path(),
            &[shukuzo_test_support::spec::small_genesis()],
        );
        let budget = Arc::new(Budget::new(64 << 20).unwrap());
        let lease = {
            let _files = store.core().files.read();
            store.core().lease(0)
        };
        let mut ordered = RunBuilder::new(&store, 11, Some(&budget), Arc::new(lease)).unwrap();
        ordered.scratch.as_mut().unwrap().fan_in = 2;
        assert_eq!(ordered.charge.bytes(), 0);
        crate::probe::tests::clear(crate::probe::Site::TermBytesWritten);
        for batch in 0..BATCHES as u8 {
            ordered.batch(&[key(&[batch], 11)]).unwrap();
            assert_eq!(ordered.charge.bytes(), ordered.runs.capacity() * size_of::<Run>());
        }
        let ordered = ordered.finish().unwrap();
        assert!(ordered.source.runs.len() <= 2);
        assert_eq!(ordered.charge.bytes(), ordered.source.runs.capacity() * size_of::<Run>());
        let actual = ordered
            .indexed_rows(BATCH_BYTES, None)
            .unwrap()
            .map(|row| row.map(|row| row.row))
            .collect::<Result<Vec<_>, _>>()
            .unwrap();
        let expected = (0..BATCHES as u8)
            .map(|batch| {
                raw::storage(&[batch], 11, Some(merkle::StorageBytes::inline(&[])), BATCH_BYTES)
                    .unwrap()
            })
            .collect::<Vec<_>>();
        assert_eq!(actual, expected);
        let written = crate::probe::tests::counted(crate::probe::Site::TermBytesWritten);
        let bound = BATCHES * TERM_BYTES * (BATCHES.ilog2() as usize + 1);
        assert!(
            written <= bound,
            "64 one-row runs wrote {written} bytes, above the O(n log n) bound of {bound}"
        );
    }

    #[test]
    fn same_batch_last_insertion_wins() {
        let directory = shukuzo_test_utils::directory::scratch();
        let store = crate::store::tests::open(
            directory.path(),
            &[shukuzo_test_support::spec::small_genesis()],
        );
        let budget = Arc::new(Budget::new(64 << 20).unwrap());
        let lease = {
            let _files = store.core().files.read();
            store.core().lease(0)
        };
        let mut ordered = RunBuilder::new(&store, 11, Some(&budget), Arc::new(lease)).unwrap();
        let row = |present: bool| {
            raw::storage(
                b"term",
                11,
                if present { Some(merkle::StorageBytes::inline(&[])) } else { None },
                BATCH_BYTES,
            )
            .unwrap()
        };
        ordered.push(row(true)).unwrap();
        ordered.push(row(false)).unwrap();
        let actual = ordered
            .finish()
            .unwrap()
            .indexed_rows(BATCH_BYTES, None)
            .unwrap()
            .map(|row| row.map(|row| row.row))
            .collect::<Result<Vec<_>, _>>()
            .unwrap();
        assert_eq!(actual, [row(false)]);
    }

    #[test]
    fn cross_batch_last_insertion_wins_through_repartitioning() {
        let directory = shukuzo_test_utils::directory::scratch();
        let store = crate::store::tests::open(
            directory.path(),
            &[shukuzo_test_support::spec::small_genesis()],
        );
        let budget = Arc::new(Budget::new(64 << 20).unwrap());
        for fan_in in [1, 2] {
            let lease = {
                let _files = store.core().files.read();
                store.core().lease(0)
            };
            let mut ordered = RunBuilder::new(&store, 11, Some(&budget), Arc::new(lease)).unwrap();
            ordered.scratch.as_mut().unwrap().fan_in = fan_in;
            for (batch, present) in [true, false, true, false].into_iter().enumerate() {
                let expected = raw::storage(
                    b"term",
                    11,
                    if present { Some(merkle::StorageBytes::inline(&[])) } else { None },
                    BATCH_BYTES,
                )
                .unwrap();
                ordered.batch(core::slice::from_ref(&expected)).unwrap();
                let actual = merged_runs(&ordered.runs, Some(&budget))
                    .unwrap()
                    .map(|term| {
                        let term = term.unwrap();
                        (term.row.key().to_vec(), term.row.block, term.present)
                    })
                    .collect::<Vec<_>>();
                assert_eq!(
                    actual,
                    [(expected.key().to_vec(), expected.block, present)],
                    "fan_in={fan_in}, batch={batch}, present={present}"
                );
            }
        }
    }

    #[test]
    fn snapshot_refusal_precedes_allocation() {
        let directory = shukuzo_test_utils::directory::scratch();
        let store = crate::store::tests::open(
            directory.path(),
            &[shukuzo_test_support::spec::small_genesis()],
        );
        let ceiling = Arc::new(atomic::AtomicUsize::new(usize::MAX));
        let admitted = Arc::clone(&ceiling);
        let usage = Arc::new(atomic::AtomicUsize::new(0));
        let observed = Arc::clone(&usage);
        let budget = Arc::new(
            Budget::with_reservation(32 << 20, move |used| {
                if used > admitted.load(atomic::Ordering::Relaxed) {
                    return Err(shukuzo_core::memory::MemoryError::Exhausted);
                }
                observed.store(used, atomic::Ordering::Relaxed);
                Ok(())
            })
            .unwrap(),
        );
        let lease = {
            let _files = store.core().files.read();
            store.core().lease(0)
        };
        let mut ordered = RunBuilder::new(&store, 11, Some(&budget), Arc::new(lease)).unwrap();
        ceiling.store(ordered.charge.bytes(), atomic::Ordering::Relaxed);
        assert!(ordered.push(key(&[1], 11)).is_err());

        let refusing = Arc::new(
            Budget::with_reservation(32 << 20, |_| {
                Err(shukuzo_core::memory::MemoryError::Exhausted)
            })
            .unwrap(),
        );
        let (_, boundary_bytes) = crate::tests::allocated_bytes(|| refusing.charge(0));
        let (result, refused_bytes) = crate::tests::allocated_bytes(|| {
            write_run(
                directory.path(),
                usize::MAX,
                0,
                iter::empty::<Result<Term<'static>, StoreError>>(),
                Some(&refusing),
            )
        });
        assert!(result.is_err());
        assert_eq!(refused_bytes, boundary_bytes, "run name/path allocated before admission");

        let normal = Arc::new(Budget::new(32 << 20).unwrap());
        let lease = {
            let _files = store.core().files.read();
            store.core().lease(0)
        };
        let mut ordered = RunBuilder::new(&store, 11, Some(&normal), Arc::new(lease)).unwrap();
        ordered.batch(&[key(&[1], 11)]).unwrap();
        let buffer = Arc::new(
            Budget::with_reservation(32 << 20, |used| {
                if used > size_of::<BufReader<std::fs::File>>() {
                    return Err(shukuzo_core::memory::MemoryError::Exhausted);
                }
                Ok(())
            })
            .unwrap(),
        );
        assert!(merged_runs(&ordered.runs, Some(&buffer)).is_err());

        ceiling.store(usize::MAX, atomic::Ordering::Relaxed);
        let merged = merged_files(&store, &budget, 9, 1024);
        assert_eq!(crate::close::snapshot::live_members(&merged).unwrap(), 11);
        let base = usage.load(atomic::Ordering::Relaxed);
        let Source::Files { inputs, .. } = &merged.source else { panic!("file inputs") };
        let metadata = inputs.len()
            * (size_of::<Leaf<'static>>() + size_of::<bool>() + size_of::<Term<'static>>());
        let allowances = inputs
            .iter()
            .map(|input| match input {
                Input::File { cursor, .. } => cursor.allowance,
                Input::Runs { .. } => panic!("kept file inputs"),
            })
            .collect::<Vec<_>>();
        let needed = metadata + allowances.iter().sum::<usize>();
        for bytes in [metadata + allowances[0] - 1, needed - 1] {
            ceiling.store(base + bytes, atomic::Ordering::Relaxed);
            let error = crate::close::snapshot::live_members(&merged).unwrap_err();
            assert_eq!(error.kind(), crate::ErrorKind::Exhausted);
        }
        ceiling.store(base + needed, atomic::Ordering::Relaxed);
        assert_eq!(crate::close::snapshot::live_members(&merged).unwrap(), 11);

        ceiling.store(usize::MAX, atomic::Ordering::Relaxed);
        let subject = Entry::Index(crate::import::index::tests::path(
            sp_core::crypto::AccountId32::type_info(),
        ));
        let sources = crate::import::index::tests::schema(
            &crate::import::index::tests::metadata(false),
            &crate::import::index::tests::extension(false),
            &subject,
        )
        .unwrap()
        .unwrap();
        let storage = Arc::clone(&sources.values().next().unwrap().0);
        let text = "excluded".repeat(129);
        let payload_bytes = text.len();
        let excluded = Entry::Index(scale_info::Path { segments: vec![text] });
        let declarations = [(
            0..=9,
            Some(std::collections::BTreeMap::from([(excluded.clone(), (storage, Vec::new()))])),
        )];
        let base = usage.load(atomic::Ordering::Relaxed);
        let shared = size_of::<(BTreeSet<Entry>, Charge)>() + 2 * size_of::<usize>();
        let node = crate::availability::tree_bytes::<Entry>(1).unwrap();
        let entry_bytes = crate::availability::entry_bytes(&excluded).unwrap();
        for bytes in [shared - 1, shared + node + entry_bytes - 1] {
            ceiling.store(base + bytes, atomic::Ordering::Relaxed);
            let (result, copies) = crate::tests::allocations_of(payload_bytes, || {
                crate::import::index::occurrence_exclusions(&declarations, 9, Some(&budget))
            });
            assert!(matches!(result, Err(error) if error.kind() == crate::ErrorKind::Exhausted));
            assert_eq!(copies, 0, "exclusion payload cloned before admission");
        }
        ceiling.store(usize::MAX, atomic::Ordering::Relaxed);
        assert!(
            crate::import::index::occurrence_exclusions(&declarations, 9, Some(&budget))
                .unwrap()
                .0
                .contains(&excluded)
        );

        let entry = Entry::Index(scale_info::Path { segments: vec!["generated".into()] });
        let snapshot_kind =
            crate::file::Kind::Storage(crate::file::Storage::Snapshot(entry.clone()));
        let previous = crate::close::tests::native_record(
            &store,
            &snapshot_kind,
            crate::file::Range::Snapshot(0),
            Vec::new(),
        );
        let changes = crate::file::Kind::Storage(crate::file::Storage::Changes(entry.clone()));
        let mut record = crate::close::tests::native_record(
            &store,
            &changes,
            crate::file::Range::Changes(1..=1),
            Vec::new(),
        );
        let counts_payload = vec![42; 1021];
        let payload_bytes = counts_payload.len();
        record.writes =
            crate::file::LogicalWrites::new(vec![(Entry::Child(counts_payload.into()), 1)])
                .unwrap();
        for record in [&previous, &record] {
            store.core().checked.lock().insert(&record.file.hash());
        }
        let current = std::collections::BTreeMap::from([(
            (changes, 1),
            crate::close::snapshot::Current {
                range: record.range,
                blocks: crate::close::snapshot::Counts::new(),
                runs: Some(Arc::new(
                    RunBuilder::new(&store, 1, Some(&normal), {
                        let _files = store.core().files.read();
                        Arc::new(store.core().lease(1))
                    })
                    .unwrap()
                    .finish()
                    .unwrap(),
                )),
            },
        )]);
        let excluded = crate::import::index::occurrence_exclusions(&[], 1, Some(&normal)).unwrap();
        let previous = {
            let _files = store.core().files.read();
            crate::pin::Kept::new(store.core(), &(snapshot_kind, 0), previous).unwrap()
        };
        let writing = crate::close::Writing::new(&store).unwrap();
        let lease = Arc::new(store.core().lease(0));
        let (merged, copies) = crate::tests::allocations_of(payload_bytes, || {
            crate::close::snapshot::merged(
                &crate::close::snapshot::Merging {
                    writing: &writing,
                    files: &store.core().published.load().published.catalogue,
                    lease: &lease,
                },
                &entry,
                crate::close::snapshot::Previous { block: 0, kept: &previous },
                1,
                &current,
                excluded,
                Some(&normal),
            )
        });
        let _ = merged.unwrap();
        assert_eq!(copies, 0, "merged inputs cloned unused LogicalWrites payload");
    }

    #[test]
    fn run_refusal_precedes_insertion() {
        let directory = shukuzo_test_utils::directory::scratch();
        let store = crate::store::tests::open(
            directory.path(),
            &[shukuzo_test_support::spec::small_genesis()],
        );
        let budget = Arc::new(
            Budget::with_reservation(32 << 20, |_| {
                Err(shukuzo_core::memory::MemoryError::Exhausted)
            })
            .unwrap(),
        );
        let lease = {
            let _files = store.core().files.read();
            store.core().lease(0)
        };
        assert!(RunBuilder::new(&store, 0, Some(&budget), Arc::new(lease)).is_err());
    }
}
