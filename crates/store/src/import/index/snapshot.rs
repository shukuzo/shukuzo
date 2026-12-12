use core::cmp::Ordering;
use core::fmt::Write as _;
use core::iter;
use core::num::NonZero;
use std::borrow::Cow;
use std::collections::BinaryHeap;
use std::io::{BufRead, BufReader, BufWriter, Read, Write as _};
use std::path::PathBuf;
use std::sync::Arc;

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

/// Sorted rows: the runs spilled to scratch, oldest first, then the newest rows, still in memory.
pub(crate) struct Sorted {
    runs: Vec<Run>,
    rows: Vec<raw::Row>,
}

impl Sorted {
    /// The sorted terms: the rows in memory as they are, or merged with the spilled runs.
    fn terms<'sorted>(
        &'sorted self,
        budget: Option<&Arc<Budget>>,
    ) -> Result<Box<dyn Iterator<Item = Result<Term<'sorted>, StoreError>> + 'sorted>, StoreError>
    {
        if self.runs.is_empty() {
            return Ok(Box::new(self.rows.iter().map(|row| Term::new(Cow::Borrowed(row), 0))));
        }
        let mut charge = crate::import::charge(budget, 0)?;
        let mut leaves = Vec::new();
        charge.reserve(&mut leaves, self.runs.len() + usize::from(!self.rows.is_empty()))?;
        for run in &self.runs {
            charge.grow(IO_BUFFER)?;
            leaves.push(Leaf::Run(read_run(&run.path)?));
        }
        if !self.rows.is_empty() {
            leaves.push(Leaf::Rows(self.rows.iter()));
        }
        Ok(Box::new(merge(leaves, charge, Leaf::next)?))
    }
}

/// The sorted rows of one index file or snapshot, with the scratch their runs spilled to.
pub(crate) struct Runs {
    source: Sorted,
    _directory: Option<tempfile::TempDir>,
    charge: Charge,
    _lease: Arc<crate::store::Lease>,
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
        Ok(Runs {
            source: Sorted { runs, rows: self.rows },
            _directory: self.scratch.map(|scratch| scratch.directory),
            charge: self.charge,
            _lease: self.lease,
        })
    }
}

impl Runs {
    pub(crate) fn indexed_rows<'runs>(
        &'runs self,
        allowance: usize,
    ) -> Result<Box<dyn Iterator<Item = Result<raw::Row, StoreError>> + 'runs>, StoreError> {
        Ok(terms_to_rows(self.source.terms(self.charge.budget())?, allowance))
    }

    /// The sorted rows still in memory, every row when nothing spilled.
    pub(crate) fn rows(&self) -> &[raw::Row] {
        &self.source.rows
    }
}

fn terms_to_rows<'rows>(
    rows: Box<dyn Iterator<Item = Result<Term<'rows>, StoreError>> + 'rows>,
    allowance: usize,
) -> Box<dyn Iterator<Item = Result<raw::Row, StoreError>> + 'rows> {
    Box::new(rows.map(move |term| term.and_then(|term| owned_row(term, allowance))))
}

/// The row of `term` owned, refused past `allowance` bytes.
fn owned_row(term: Term<'_>, allowance: usize) -> Result<raw::Row, StoreError> {
    let Term { row, present: _, source: _ } = term;
    if row.bytes() > allowance {
        return Err(StoreError::InsufficientMemory);
    }
    Ok(row.into_owned())
}

/// One merge input's reader: one spilled run, or the rows still in memory.
enum Leaf<'sorted> {
    Run(BufReader<std::fs::File>),
    Rows(core::slice::Iter<'sorted, raw::Row>),
}

impl<'sorted> Leaf<'sorted> {
    fn next(&mut self, source: usize) -> Result<Option<Term<'sorted>>, StoreError> {
        match self {
            Leaf::Run(input) => next_run(input, source),
            Leaf::Rows(rows) => {
                rows.next().map(|row| Term::new(Cow::Borrowed(row), source)).transpose()
            }
        }
    }
}

pub(crate) enum Rows<'rows> {
    #[cfg(test)]
    Slice(&'rows [crate::import::Row]),
    Runs {
        runs: &'rows Runs,
    },
}

impl<'rows> Rows<'rows> {
    pub(crate) fn native(
        &self,
        allowance: usize,
    ) -> Result<Box<dyn Iterator<Item = Result<raw::Row, StoreError>> + 'rows>, StoreError> {
        match self {
            #[cfg(test)]
            Self::Slice(rows) => {
                Ok(Box::new((*rows).iter().map(move |crate::import::Row { key, block, value }| {
                    raw::storage(
                        key,
                        *block,
                        value.as_ref().map(shukuzo_core::merkle::StorageBytes::as_slice),
                        allowance,
                    )
                })))
            }
            Self::Runs { runs } => (*runs).indexed_rows(allowance),
        }
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use shukuzo_core::merkle::{self, Entry};
    /// The allocation sizes the Index tests count.
    pub(crate) mod sizes {
        use crate::import::index::snapshot;

        pub(crate) const IO_BUFFER: usize = snapshot::IO_BUFFER;
    }

    use core::sync::atomic;

    use super::*;

    use parity_scale_codec::Encode as _;

    use crate::import::BATCH_BYTES;

    impl Runs {
        pub(crate) fn charge(&self) -> &Charge {
            &self.charge
        }

        pub(crate) fn directory(&self) -> &tempfile::TempDir {
            self._directory.as_ref().expect("a builder with scratch keeps its directory")
        }

        /// The bytes sorted rows hold: their run descriptors and the rows kept in memory.
        pub(crate) fn held(&self) -> usize {
            let sorted = &self.source;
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
        let actual =
            ordered.indexed_rows(BATCH_BYTES).unwrap().collect::<Result<Vec<_>, _>>().unwrap();
        assert_eq!(actual, expected);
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
        let actual =
            ordered.indexed_rows(BATCH_BYTES).unwrap().collect::<Result<Vec<_>, _>>().unwrap();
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
            .indexed_rows(BATCH_BYTES)
            .unwrap()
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
        let budget = Arc::new(
            Budget::with_reservation(32 << 20, move |used| {
                if used > admitted.load(atomic::Ordering::Relaxed) {
                    return Err(shukuzo_core::memory::MemoryError::Exhausted);
                }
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
