use core::cmp::Ordering;
use core::iter;
use core::num::NonZero;
use std::borrow::Cow;
use std::collections::BinaryHeap;
use std::io::{BufRead, BufReader, BufWriter, Read, Write as _};
use std::path::PathBuf;
use std::sync::Arc;

use crate::StoreError;
use crate::file::raw::{self, Presence};

const IO_BUFFER: usize = 8 << 10;
/// Bytes that open a run term: the key length, the block and the presence flag.
const TERM_HEADER_BYTES: usize = 2 * size_of::<u32>() + size_of::<u8>();

pub(crate) struct Run {
    path: PathBuf,
    level: usize,
}

const _: () = assert!(
    size_of::<Run>() == size_of::<PathBuf>() + size_of::<usize>(),
    "a run is its path and level, with no padding",
);

/// Sorted rows: the runs spilled to scratch, oldest first, then the newest rows, still in memory.
pub(crate) struct Sorted {
    runs: Vec<Run>,
    rows: Vec<raw::Row>,
}

/// The sorted rows of one index file or snapshot, with the scratch their runs spilled to.
#[expect(dead_code, reason = "keeps the run directory and snapshot lease until the readers drop")]
pub(crate) struct Runs {
    source: Sorted,
    directory: tempfile::TempDir,
    lease: Arc<crate::store::Lease>,
}

/// One merge term: a row and the input it came from.
struct Term<'row> {
    row: Cow<'row, raw::Row>,
    source: usize,
}

impl Term<'_> {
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

fn read_whole<R: Read>(input: &mut R, output: &mut [u8]) -> Result<(), StoreError> {
    input.read_exact(output).map_err(StoreError::Read)?;
    Ok(())
}

fn write_run<'row, I: Iterator<Item = Result<Term<'row>, StoreError>>>(
    directory: &std::path::Path,
    ordinal: usize,
    level: usize,
    rows: I,
) -> Result<Run, StoreError> {
    let path = directory.join(format!("terms-{ordinal}.run"));
    let mut output = BufWriter::with_capacity(
        IO_BUFFER,
        std::fs::File::create_new(&path).map_err(crate::error::access(&path))?,
    );
    for term in rows {
        let Term { row, source: _ } = term?;
        let present = crate::file::storage(row.payload())?.is_some();
        let key = row.key();
        let Ok(length) = u32::try_from(key.len()) else { return Err(StoreError::KeyTooLong) };
        output.write_all(&length.to_le_bytes()).map_err(StoreError::Write)?;
        output.write_all(&row.block.to_le_bytes()).map_err(StoreError::Write)?;
        output.write_all(&[u8::from(present)]).map_err(StoreError::Write)?;
        output.write_all(key).map_err(StoreError::Write)?;
    }
    output.flush().map_err(StoreError::Write)?;
    Ok(Run { path, level })
}

fn read_run(path: &std::path::Path) -> Result<BufReader<std::fs::File>, StoreError> {
    Ok(BufReader::with_capacity(
        IO_BUFFER,
        std::fs::File::open(path).map_err(crate::error::access(path))?,
    ))
}

fn next_run<'row, R: BufRead>(
    input: &mut R,
    source: usize,
) -> Result<Option<Term<'row>>, StoreError> {
    if input.fill_buf().map_err(StoreError::Read)?.is_empty() {
        return Ok(None);
    }
    let mut header = [0; TERM_HEADER_BYTES];
    read_whole(input, &mut header)?;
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
    let presence = if present == 0 { Presence::Absent } else { Presence::Present };
    Ok(Some(Term { row: Cow::Owned(raw::presence(key, block, presence)), source }))
}

fn merged_runs<'row>(
    runs: &[Run],
) -> Result<impl Iterator<Item = Result<Term<'row>, StoreError>>, StoreError> {
    let inputs: Result<_, _> = runs.iter().map(|run| read_run(&run.path)).collect();
    merge(inputs?, next_run)
}

fn merge<'row, T, F: FnMut(&mut T, usize) -> Result<Option<Term<'row>>, StoreError>>(
    mut inputs: Vec<T>,
    mut next: F,
) -> Result<impl Iterator<Item = Result<Term<'row>, StoreError>>, StoreError> {
    let mut heap = BinaryHeap::with_capacity(inputs.len());
    for (source, input) in inputs.iter_mut().enumerate() {
        if let Some(row) = next(input, source)? {
            heap.push(row);
        }
    }
    Ok(iter::from_fn(move || {
        let row = heap.pop()?;
        let input = inputs.get_mut(row.source).expect("a heap term's source indexes an input");
        match next(input, row.source) {
            Ok(Some(term)) => heap.push(term),
            Ok(None) => {}
            Err(error) => return Some(Err(error)),
        }
        // Bound: each pop consumes a term until the heap ends or the row changes.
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

/// Sorts `rows` by key and block, keeping of equal rows the last inserted.
fn sort(rows: &mut Vec<raw::Row>) {
    #[expect(
        clippy::disallowed_methods,
        reason = "of rows with one key and block the last pushed wins, so equal rows keep their order"
    )]
    rows.sort_by(|left, right| {
        left.key().cmp(right.key()).then_with(|| left.block.cmp(&right.block))
    });
    rows.dedup_by(keep_later);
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
) -> Result<bool, StoreError> {
    let Some(first) = runs.iter().position(|run| run.level == level) else { return Ok(false) };
    let count =
        runs.iter().skip(first).take_while(|run| run.level == level).take(fan_in + 1).count();
    if count <= fan_in {
        return Ok(false);
    }
    let next_level = level + usize::from(fan_in > 1);
    let group = runs.get(first..first + count).expect("the counted runs lie within the list");
    let replacement = write_run(directory, *next_run, next_level, merged_runs(group)?)?;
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
) -> Result<Vec<Run>, StoreError> {
    let width = NonZero::<usize>::MIN.saturating_add(fan_in);
    // Bound: each pass merges runs in groups of fan_in + 1 until at most fan_in remain.
    while runs.len() > fan_in {
        let mut next = Vec::with_capacity(runs.len().div_ceil(width.get()));
        #[expect(
            clippy::disallowed_methods,
            reason = "the width is a NonZero, so chunks cannot panic"
        )]
        for group in runs.chunks(width.get()) {
            let level =
                group.iter().fold(0, |level, run| level.max(run.level)) + usize::from(fan_in > 1);
            next.push(write_run(directory, *next_run, level, merged_runs(group)?)?);
            *next_run += 1;
            for run in group {
                std::fs::remove_file(&run.path).map_err(crate::error::access(&run.path))?;
            }
        }
        runs = next;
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
    runs: Vec<Run>,
    scratch: Scratch,
    lease: Arc<crate::store::Lease>,
    point: u32,
    next_run: usize,
}

impl RunBuilder {
    pub(crate) fn new_in(scratch: Scratch, point: u32, lease: Arc<crate::store::Lease>) -> Self {
        Self { rows: Vec::new(), bytes: 0, runs: Vec::new(), scratch, lease, point, next_run: 0 }
    }

    pub(crate) const fn point(&self) -> u32 {
        self.point
    }

    /// Adds one row; of rows with one key and block, the last added wins.
    pub(crate) fn push(&mut self, row: raw::Row) -> Result<(), StoreError> {
        let held = row.capacity() + size_of::<raw::Row>();
        if held > crate::import::BATCH_BYTES.saturating_sub(self.bytes) && !self.rows.is_empty() {
            self.spill()?;
        }
        self.rows.push(row);
        self.bytes += held;
        Ok(())
    }

    pub(crate) fn finish(mut self) -> Result<Runs, StoreError> {
        sort(&mut self.rows);
        let Scratch { directory, fan_in } = self.scratch;
        let runs = finish_runs(self.runs, fan_in, directory.path(), &mut self.next_run)?;
        Ok(Runs { source: Sorted { runs, rows: self.rows }, directory, lease: self.lease })
    }

    /// Writes the rows in memory as one sorted run, then merges any level that grew past the
    /// fan-in.
    fn spill(&mut self) -> Result<(), StoreError> {
        let Scratch { directory, fan_in } = &self.scratch;
        let mut rows = core::mem::take(&mut self.rows);
        sort(&mut rows);
        let terms = rows.iter().map(|row| Ok(Term { row: Cow::Borrowed(row), source: 0 }));
        let run = write_run(directory.path(), self.next_run, 0, terms)?;
        drop(rows);
        self.bytes = 0;
        self.next_run += 1;
        self.runs.push(run);
        let mut level = 0;
        // Bound: each merge reduces the run count until the next level fits its fan-in.
        while merge_level(&mut self.runs, level, *fan_in, directory.path(), &mut self.next_run)? {
            level += 1;
        }
        Ok(())
    }
}

impl Runs {
    pub(crate) fn indexed_rows<'runs>(
        &'runs self,
    ) -> Result<Box<dyn Iterator<Item = Result<raw::Row, StoreError>> + 'runs>, StoreError> {
        if self.source.runs.is_empty() {
            return Ok(Box::new(self.source.rows.iter().cloned().map(Ok)));
        }
        let mut leaves = Vec::with_capacity(self.source.runs.len() + 1);
        for run in &self.source.runs {
            leaves.push(Leaf::Run(read_run(&run.path)?));
        }
        if !self.source.rows.is_empty() {
            leaves.push(Leaf::Rows(self.source.rows.iter()));
        }
        Ok(Box::new(merge(leaves, Leaf::next)?.map(|term| term.map(|term| term.row.into_owned()))))
    }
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
            Leaf::Rows(rows) => Ok(rows.next().map(|row| Term { row: Cow::Borrowed(row), source })),
        }
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use parity_scale_codec::Encode as _;
    use shukuzo_core::merkle::{self, Entry};

    use super::*;

    impl Runs {
        pub(crate) fn directory(&self) -> &tempfile::TempDir {
            &self.directory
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

    fn test_store() -> (shukuzo_test_utils::directory::Scratch, Arc<crate::Store>) {
        let directory = shukuzo_test_utils::directory::scratch();
        let store = crate::store::tests::open(
            directory.path(),
            &[shukuzo_test_support::spec::small_genesis()],
        );
        (directory, store)
    }

    fn builder(store: &crate::Store, fan_in: usize) -> RunBuilder {
        let lease = {
            let _files = store.core().files.read();
            store.core().lease(0)
        };
        RunBuilder::new_in(
            Scratch { directory: store.pending().unwrap(), fan_in },
            11,
            Arc::new(lease),
        )
    }

    #[test]
    fn changes_ordering_preserves_each_block_and_presence() {
        let (_directory, store) = test_store();
        let mut ordered = builder(&store, 1);
        let term = |value: u8| (vec![value], Entry::Extrinsics, vec![0_u8]).encode();
        let row = |value, block, present: bool| {
            raw::storage(
                &term(value),
                block,
                if present { Some(merkle::StorageBytes::inline(&[])) } else { None },
                crate::import::BATCH_BYTES,
            )
            .unwrap()
        };
        let expected =
            vec![row(1, 11, false), row(1, 12, true), row(2, 11, true), row(2, 13, false)];
        ordered.batch(&[expected[3].clone(), expected[1].clone()]).unwrap();
        ordered.batch(&[expected[2].clone(), expected[0].clone(), expected[1].clone()]).unwrap();
        assert!(ordered.runs.len() <= 1);
        let ordered = ordered.finish().unwrap();
        let actual = ordered.indexed_rows().unwrap().collect::<Result<Vec<_>, _>>().unwrap();
        assert_eq!(actual, expected);
    }

    #[test]
    fn run_builder_rewrites_rows_logarithmically() {
        let batches = 64_u8;
        let (_directory, store) = test_store();
        let mut ordered = builder(&store, 2);
        for batch in 0..batches {
            ordered.batch(&[key(&[batch], 11)]).unwrap();
        }
        let ordered = ordered.finish().unwrap();
        assert!(ordered.source.runs.len() <= 2);
        let actual = ordered.indexed_rows().unwrap().collect::<Result<Vec<_>, _>>().unwrap();
        let expected = (0..batches)
            .map(|batch| {
                raw::storage(
                    &[batch],
                    11,
                    Some(merkle::StorageBytes::inline(&[])),
                    crate::import::BATCH_BYTES,
                )
                .unwrap()
            })
            .collect::<Vec<_>>();
        assert_eq!(actual, expected);
    }

    #[test]
    fn cross_batch_last_insertion_wins_through_repartitioning() {
        let (_directory, store) = test_store();
        for fan_in in [1, 2] {
            let mut ordered = builder(&store, fan_in);
            for (batch, present) in [true, false, true, false].into_iter().enumerate() {
                let expected = raw::storage(
                    b"term",
                    11,
                    if present { Some(merkle::StorageBytes::inline(&[])) } else { None },
                    crate::import::BATCH_BYTES,
                )
                .unwrap();
                ordered.batch(core::slice::from_ref(&expected)).unwrap();
                let actual = merged_runs(&ordered.runs)
                    .unwrap()
                    .map(|term| {
                        let term = term.unwrap();
                        let present = crate::file::storage(term.row.payload()).unwrap().is_some();
                        (term.row.key().to_vec(), term.row.block, present)
                    })
                    .collect::<Vec<_>>();
                assert_eq!(
                    actual,
                    [(expected.key().to_vec(), expected.block, present)],
                    "fan_in={fan_in}, batch={batch}, present={present}"
                );
            }
        }
        let mut ordered = builder(&store, crate::store::SCRATCH_FAN_IN);
        let row = |present: bool| {
            raw::storage(
                b"term",
                11,
                if present { Some(merkle::StorageBytes::inline(&[])) } else { None },
                crate::import::BATCH_BYTES,
            )
            .unwrap()
        };
        ordered.push(row(true)).unwrap();
        ordered.push(row(false)).unwrap();
        let finished = ordered.finish().unwrap();
        let actual = finished.indexed_rows().unwrap().collect::<Result<Vec<_>, _>>().unwrap();
        assert_eq!(actual, [row(false)]);
    }
}
