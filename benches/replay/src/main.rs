//! Replays the closed history of a store copy into a new store, as a node that received it from
//! peers writes it: each closed range's Changes file is read through the reader of a received
//! file, each of its blocks materialized on the new store's state and committed with the copy's
//! header, finality and body, and each closed range's files are compared with the copy's before
//! the range is pruned. Each range whose file names differ is written and the replay goes on; it
//! fails at the end where any did.
//!
//! `shukuzo-replay <chain spec> <source store> <target store>` admits the source as a reader does
//! and creates the target with the spec's chain and the source's file length, pruned to the last
//! 256 blocks. Run again on a target it left, it resumes from the target's durable head. It raises
//! its open-file limit as the node does. Before starting a node on a replay target, create
//! `<base>/chains/<chain-id>/history/` beside `store/`.

#![forbid(unsafe_code)]

use core::num::NonZeroU32;
use core::ops::RangeInclusive;
use core::time::Duration;
use std::collections::{BTreeMap, BTreeSet};
use std::ffi::OsString;
use std::fs;
use std::io::{self, BufWriter, Read as _, Write};
use std::path::{Path, PathBuf};
use std::process::ExitCode;
use std::sync::Arc;
use std::time::Instant;

use parity_scale_codec::Encode as _;
use rustix::time::ClockId;
use sc_client_api::backend::{Backend as _, BlockImportOperation as _, NewBlockState};
use sc_executor_common::error::WasmError;
use shukuzo_core::merkle::Entry;
use shukuzo_executor::Executor;
use shukuzo_store::chain::Request;
use shukuzo_store::file::{self, Kind, Range};
use shukuzo_store::finality::Finalized;
use shukuzo_store::pruning::Pruning;
use shukuzo_store::replay::{self, Received};
use shukuzo_store::testing::Snapshot;
use shukuzo_store::{
    Budgets, File, Materialized, Resources, SeedableRandomState, Store, StoreError,
};
use sp_runtime::generic::BlockId;
use sp_storage::Storage;

/// The node's allocator, so the peak resident size is the one a node replaying the files reaches.
#[global_allocator]
static ALLOCATOR: shukuzo_allocator::Allocator = shukuzo_allocator::Allocator {};

/// The node's cache, of each store.
const CACHE_BYTES: u64 = 256 << 20;
/// Exit code of a rejected command line.
const EXIT_USAGE: u8 = 2;
/// The process status field of the peak resident size.
const PEAK: &[u8] = b"VmHWM:";
/// The process status field of the resident size.
const RESIDENT: &[u8] = b"VmRSS:";
/// The bytes of a chain spec read; Finney's raw spec is 12 MB.
const SPEC_BYTES: u64 = 64 << 20;
/// The process status, which holds the resident sizes.
const STATUS: &str = "/proc/self/status";
/// The bytes of the process status read.
const STATUS_BYTES: u64 = 64 << 10;
/// What the program takes, written in front of a rejected command line.
const USAGE: &str = "usage: shukuzo-replay <chain spec> <source store> <target store>";
/// The blocks whose states and bodies the target keeps.
const WINDOW: NonZeroU32 = NonZeroU32::new(256).unwrap();

/// The rows of a block's main storage or of one child trie.
type Rows = Vec<(Vec<u8>, Option<Vec<u8>>)>;

/// Reasons the replay fails, each written by `report`.
#[derive(Debug)]
enum RunError {
    Absent { block: u32 },
    Client(Box<sp_blockchain::Error>),
    Closed { blocks: RangeInclusive<u32>, closed: Option<RangeInclusive<u32>> },
    Descriptors(fdlimit::Error),
    Differing { ranges: usize },
    Executor(WasmError),
    MalformedStatus,
    Output(io::Error),
    Read { path: PathBuf, source: io::Error },
    Store(StoreError),
    Usage { count: usize },
}

impl From<sp_blockchain::Error> for RunError {
    fn from(source: sp_blockchain::Error) -> Self {
        Self::Client(Box::new(source))
    }
}

impl From<WasmError> for RunError {
    fn from(source: WasmError) -> Self {
        Self::Executor(source)
    }
}

impl From<io::Error> for RunError {
    fn from(source: io::Error) -> Self {
        Self::Output(source)
    }
}

impl From<StoreError> for RunError {
    fn from(source: StoreError) -> Self {
        Self::Store(source)
    }
}

/// A source store replayed into a target store, and what the replay read and cost so far.
struct Replay {
    source: Arc<Store>,
    target: Arc<Store>,
    /// The source's files as it opened.
    catalogue: Snapshot,
    figures: Figures,
    stages: Stages,
    /// The closed ranges whose file names differ from the source's.
    differing: usize,
}

/// What a replay read.
#[derive(Debug, Default)]
struct Figures {
    /// The closed ranges replayed.
    ranges: usize,
    /// Their rows, main and child.
    rows: u64,
    /// The bytes of their Changes files.
    changes: u64,
    /// The largest Changes file.
    largest: Option<Measured<u64>>,
    /// The Changes file whose open charged the most reader workspace.
    workspace: Option<Measured<usize>>,
    /// The block with the most rows.
    longest: Option<Block>,
    /// The block with the most key and value bytes.
    heaviest: Option<Block>,
    /// The runtimes a node executing the blocks prepares: the genesis code and each code write.
    preparations: usize,
}

/// The Changes file over `blocks` and one of its sizes in bytes.
#[derive(Debug, PartialEq, Eq)]
struct Measured<B> {
    bytes: B,
    blocks: RangeInclusive<u32>,
}

/// The rows block `number` changes, main and child, and their key and value bytes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Block {
    number: u32,
    rows: usize,
    bytes: usize,
}

/// The process CPU time each stage of a replay took.
#[derive(Debug, Clone, Copy, Default)]
struct Stages {
    /// Reading each block's finality and body from the source.
    source: Duration,
    /// Opening each Changes file and reading each block's rows from it.
    read: Duration,
    /// Materializing each block on the target's state, which checks its root.
    trie: Duration,
    /// Committing the genesis and each block.
    commit: Duration,
    /// Closing after each commit, which drains the committed segments and closes each range.
    close: Duration,
    /// Comparing each closed range's file names with the source's.
    names: Duration,
    /// Pruning the target after each close.
    prune: Duration,
}

/// The process's CPU time and the wall clock at one moment.
#[derive(Debug, Clone, Copy)]
struct Reading {
    cpu: Duration,
    wall: Instant,
}

/// A span, written in seconds to the millisecond.
struct Seconds(Duration);

/// Blocks, written as their first and last number.
struct Blocks<'blocks>(&'blocks RangeInclusive<u32>);

fn main() -> ExitCode {
    #[expect(
        clippy::disallowed_methods,
        reason = "the binary owns the clock: a replay's wall time"
    )]
    let clock = Instant::now;
    #[expect(
        clippy::disallowed_methods,
        reason = "main reads the arguments and opens the standard streams once and passes them down"
    )]
    let (arguments, output, mut diagnostics) =
        (std::env::args_os().skip(1).collect::<Vec<_>>(), io::stdout().lock(), io::stderr().lock());
    let ran = fdlimit::raise_fd_limit()
        .map_err(RunError::Descriptors)
        .and_then(|_| run(&arguments, clock, &mut BufWriter::new(output)));
    match ran {
        Ok(_) => ExitCode::SUCCESS,
        Err(failure) => report(&failure, &mut diagnostics),
    }
}

/// Replays the store at the second argument into a new store at the third with the chain the
/// spec at the first types, and writes a line for each closed range and what the replay read and
/// cost to `output`.
fn run<W: Write>(
    arguments: &[OsString],
    clock: fn() -> Instant,
    output: &mut W,
) -> Result<Replay, RunError> {
    let count = arguments.len();
    let [spec, source, target] = arguments else { return Err(RunError::Usage { count }) };
    let started = Reading::now(clock);
    let document = bounded(Path::new(spec), SPEC_BYTES)?;
    let (source, target) = (Path::new(source), Path::new(target));
    let state = target.join("state.redb");
    let (mut replay, storage) = Replay::open(&document, source, target)?;
    drop(document);
    let opened = Reading::now(clock);
    writeln!(output, "source open: resident {} KiB", status(RESIDENT)?)?;
    let closed = replay.start(storage, output)?;
    output.flush()?;
    for (blocks, file) in replay.ranges() {
        if *blocks.end() <= closed {
            continue;
        }
        let path = source.join(file.name());
        let input =
            fs::File::open(&path).map_err(|error| RunError::Read { path, source: error })?;
        let (before, rows) = (Reading::now(clock), replay.figures.rows);
        replay.range(input, &file, blocks.clone(), output)?;
        let after = Reading::now(clock);
        let (range_rows, range_cpu) = (
            replay.figures.rows.saturating_sub(rows),
            Seconds(after.cpu.saturating_sub(before.cpu)),
        );
        write!(output, "blocks {}: {range_rows} rows, cpu {range_cpu} s; ", Blocks(&blocks))?;
        writeln!(
            output,
            "total {} rows, cpu {} s, wall {} s; target {} bytes, peak resident {} KiB",
            replay.figures.rows,
            Seconds(after.cpu.saturating_sub(started.cpu)),
            Seconds(after.wall.saturating_duration_since(started.wall)),
            replay.target.bytes()?.saturating_add(fs::metadata(&state)?.len()),
            status(PEAK)?,
        )?;
        output.flush()?;
    }
    let ended = Reading::now(clock);
    let cpu = ended.cpu.saturating_sub(started.cpu);
    writeln!(output, "{}", replay.figures)?;
    writeln!(
        output,
        "cpu {} s: open {}, {}; {} ns a row; wall {} s; peak resident {} KiB",
        Seconds(cpu),
        Seconds(opened.cpu.saturating_sub(started.cpu)),
        replay.stages,
        cpu.as_nanos().checked_div(u128::from(replay.figures.rows)).unwrap_or(0),
        Seconds(ended.wall.saturating_duration_since(started.wall)),
        status(PEAK)?,
    )?;
    output.flush()?;
    match replay.differing {
        0 => Ok(replay),
        ranges => Err(RunError::Differing { ranges }),
    }
}

/// Describes `failure` on `diagnostics` and returns the exit code for it.
fn report<W: Write>(failure: &RunError, diagnostics: &mut W) -> ExitCode {
    let (written, code) = match failure {
        RunError::Usage { count } => (
            writeln!(diagnostics, "{USAGE}: expected 3 arguments, found {count}"),
            ExitCode::from(EXIT_USAGE),
        ),
        RunError::Read { path, source } => (
            writeln!(diagnostics, "shukuzo-replay: cannot read {}: {source}", path.display()),
            ExitCode::FAILURE,
        ),
        RunError::MalformedStatus => {
            let source = io::ErrorKind::InvalidData;
            let written = writeln!(diagnostics, "shukuzo-replay: cannot read {STATUS}: {source}");
            (written, ExitCode::FAILURE)
        }
        RunError::Executor(source) => (
            writeln!(diagnostics, "shukuzo-replay: the executor does not start: {source}"),
            ExitCode::FAILURE,
        ),
        RunError::Descriptors(source) => (
            writeln!(diagnostics, "shukuzo-replay: cannot raise the open-file limit: {source}"),
            ExitCode::FAILURE,
        ),
        RunError::Store(source) => (
            writeln!(diagnostics, "shukuzo-replay: {}", shukuzo_core::error::report(source)),
            ExitCode::FAILURE,
        ),
        RunError::Client(source) => (
            writeln!(diagnostics, "shukuzo-replay: {}", shukuzo_core::error::report(&**source)),
            ExitCode::FAILURE,
        ),
        RunError::Absent { block } => (
            writeln!(
                diagnostics,
                "shukuzo-replay: the source keeps no finality or body of block {block}"
            ),
            ExitCode::FAILURE,
        ),
        RunError::Closed { blocks, closed: Some(closed) } => (
            writeln!(
                diagnostics,
                "shukuzo-replay: the target closed blocks {} where the source closed blocks {}",
                Blocks(closed),
                Blocks(blocks)
            ),
            ExitCode::FAILURE,
        ),
        RunError::Closed { blocks, closed: None } => (
            writeln!(
                diagnostics,
                "shukuzo-replay: the target closed nothing where the source closed blocks {}",
                Blocks(blocks)
            ),
            ExitCode::FAILURE,
        ),
        RunError::Differing { ranges } => (
            writeln!(
                diagnostics,
                "shukuzo-replay: the files of {ranges} closed ranges differ from the source's, \
                 each written on standard output"
            ),
            ExitCode::FAILURE,
        ),
        RunError::Output(source) => (
            writeln!(diagnostics, "shukuzo-replay: cannot write to standard output: {source}"),
            ExitCode::FAILURE,
        ),
    };
    // reason: standard error is the last channel, and a failed write has nowhere to be reported.
    written.unwrap_or(());
    code
}

impl Replay {
    /// Admits the store at `from` as a reader does, and creates the store at `into` with the
    /// chain `document` types and the source's file length, pruned to [`WINDOW`]; with the
    /// genesis storage the target commits first.
    fn open(document: &[u8], from: &Path, into: &Path) -> Result<(Self, Storage), RunError> {
        let executor = Executor::try_new(
            sc_executor_common::wasm_runtime::DEFAULT_HEAP_ALLOC_PAGES,
            NonZeroU32::MIN,
            NonZeroU32::MIN,
            None,
        )?;
        let admission = Store::admit_directory(from, CACHE_BYTES)?;
        let (existing, _) = Request::try_new(document, &executor, None, admission.chain())?;
        let source = admission.open_existing(existing, resources())?;
        let blocks_per_file = NonZeroU32::new(source.chain().blocks_per_file());
        let (request, storage) = Request::try_new(document, &executor, blocks_per_file, None)?;
        let pruning = Pruning { states: Some(WINDOW), blocks: Some(WINDOW) };
        let randomness = &shukuzo_store::testing::RANDOMNESS;
        let target = Store::open(into, request, Some(pruning), resources(), None, randomness)?;
        let catalogue = source.capture()?;
        let (figures, stages) = (Figures::default(), Stages::default());
        Ok((Self { source, target, catalogue, figures, stages, differing: 0 }, storage))
    }

    /// The source's closed Changes files in block order, each with the blocks it binds.
    fn ranges(&self) -> Vec<(RangeInclusive<u32>, File)> {
        let mut ranges = BTreeMap::new();
        for entry in self.catalogue.records() {
            if let (
                Kind::Storage(file::Storage::Changes(Entry::Main(_) | Entry::Child(_))),
                Range::Changes(blocks),
            ) = (entry.kind, &entry.record.range)
            {
                let _ = ranges.insert(*blocks.start(), (blocks.clone(), entry.record.file));
            }
        }
        ranges.into_values().collect()
    }

    /// Commits the target's genesis from `storage` where the target is new, or else closes the
    /// target and takes its last closed range, which a stopped replay may have left uncompared;
    /// compares the files of either with the source's, writing a difference to `output` and a
    /// resumed comparison, and returns its last block.
    fn start<W: Write>(&mut self, storage: Storage, output: &mut W) -> Result<u32, RunError> {
        let head = self.target.head().map(|(number, _)| number);
        let blocks = if head.is_some() {
            // reason: closing runs first, as the node's closing worker does when it starts, so a
            // range whose last block a stopped replay committed closes and is compared here.
            let _ = timed(&mut self.stages.close, || self.target.close())?;
            let target = self.target.capture()?;
            let closed = target.records().filter_map(|entry| match &entry.record.range {
                Range::Changes(blocks) if !entry.kind.is_derived() => Some(blocks.clone()),
                Range::Changes(_) | Range::Snapshot(_) | Range::Segment(_) => None,
            });
            closed.max_by_key(|blocks| *blocks.end()).unwrap_or(0..=0)
        } else {
            timed(&mut self.stages.commit, || genesis(&self.target, storage))?;
            self.figures.preparations += 1;
            0..=0
        };
        let end = *blocks.end();
        self.names(blocks.clone(), output)?;
        if let Some(head) = head {
            writeln!(output, "resumed after block {head}: blocks {} compared", Blocks(&blocks))?;
        }
        Ok(end)
    }

    /// Replays the source's closed Changes file `file` over `blocks`, read from `input`, into
    /// the target from the block after its head, closing after each commit, which closes the range
    /// at its last block, compares its files with the source's, writing a difference to `output`,
    /// and prunes the target.
    fn range<W: Write>(
        &mut self,
        input: fs::File,
        file: &File,
        blocks: RangeInclusive<u32>,
        output: &mut W,
    ) -> Result<(), RunError> {
        let chain = self.source.chain();
        let mut received = timed(&mut self.stages.read, || {
            Received::open(input, blocks.clone(), *blocks.start(), chain)
        })?;
        self.figures.measure(file, &blocks, received.workspace());
        let head = self.target.head().map(|(number, _)| number).unwrap_or(0);
        let mut closed = None;
        for number in blocks.clone() {
            // reason: the reader reads blocks in order, so the rows of committed blocks are read
            // and dropped.
            let (main, children) = timed(&mut self.stages.read, || received.rows(number))?;
            if number <= head {
                continue;
            }
            let (finalized, body) = timed(&mut self.stages.source, || block(&self.source, number))?;
            self.figures.block(number, &main, &children);
            let target = &self.target;
            let import_guard = target.import_lock().write();
            let header = finalized.header().clone();
            let block = timed(&mut self.stages.trie, || {
                Materialized::received(&target.state()?, header, main, children)
            })?;
            timed(&mut self.stages.commit, || {
                target.commit(block, body, finalized.justification())
            })?;
            drop(import_guard);
            // reason: a commit waits for closing to drain the segments before it, so closing runs
            // after each commit, as the node's closing worker does.
            closed = timed(&mut self.stages.close, || target.close())?;
        }
        if closed.as_ref() != Some(&blocks) {
            return Err(RunError::Closed { blocks, closed });
        }
        self.names(blocks, output)
    }

    /// Compares the names of the target's kept files that end in `blocks` with the source's,
    /// writing and counting a difference, then prunes the target.
    fn names<W: Write>(
        &mut self,
        blocks: RangeInclusive<u32>,
        output: &mut W,
    ) -> Result<(), RunError> {
        let (source, target) = timed(&mut self.stages.names, || {
            let target = self.target.capture()?;
            Ok::<_, StoreError>((names(&self.catalogue, &blocks), names(&target, &blocks)))
        })?;
        if source != target {
            self.differing += 1;
            write!(output, "blocks {} differ:", Blocks(&blocks))?;
            for name in source.difference(&target) {
                write!(output, " the source's {name};")?;
            }
            for name in target.difference(&source) {
                write!(output, " the target's {name};")?;
            }
            writeln!(output)?;
        }
        let _ = timed(&mut self.stages.prune, || self.target.prune())?;
        Ok(())
    }
}

impl Figures {
    /// Counts the Changes file `file` over `blocks`, whose open charged `workspace` bytes.
    fn measure(&mut self, file: &File, blocks: &RangeInclusive<u32>, workspace: usize) {
        self.ranges += 1;
        self.changes = self.changes.saturating_add(file.bytes());
        let largest = Measured { bytes: file.bytes(), blocks: blocks.clone() };
        self.largest = Some(larger(self.largest.take(), largest, |kept| kept.bytes));
        let workspace = Measured { bytes: workspace, blocks: blocks.clone() };
        self.workspace = Some(larger(self.workspace.take(), workspace, |kept| kept.bytes));
    }

    /// Counts block `number`'s rows, `main` and `children`, and the runtimes its code writes
    /// prepare.
    fn block(&mut self, number: u32, main: &Rows, children: &[(Vec<u8>, Rows)]) {
        let mut block = Block { number, rows: 0, bytes: 0 };
        for (key, value) in children.iter().flat_map(|(_, rows)| rows).chain(main) {
            block.rows += 1;
            block.bytes += key.len() + value.as_ref().map(Vec::len).unwrap_or(0);
        }
        let rows = u64::try_from(block.rows).expect("a count fits in 64 bits");
        self.rows = self.rows.saturating_add(rows);
        self.preparations += main
            .iter()
            .filter(|(key, _)| key.as_slice() == sp_storage::well_known_keys::CODE)
            .count();
        self.longest = Some(larger(self.longest, block, |kept| kept.rows));
        self.heaviest = Some(larger(self.heaviest, block, |kept| kept.bytes));
    }
}

/// Commits `store`'s genesis from `storage` as a node's client does, which closes its snapshot.
fn genesis(store: &Store, storage: Storage) -> Result<(), RunError> {
    let chain = store.chain();
    let mut operation = store.begin_operation()?;
    let _ = operation.set_genesis_state(storage, true, chain.code().version().state_version())?;
    let header = chain.genesis().clone();
    operation.set_block_data(header, Some(Vec::new()), None, None, NewBlockState::Final)?;
    Ok(store.commit_operation(operation)?)
}

/// Block `number`'s finality and body as `source` keeps them, the body as the network encodes it.
fn block(source: &Arc<Store>, number: u32) -> Result<(Finalized, Vec<u8>), RunError> {
    let at = BlockId::Number(number);
    let finalized = source.finalized(Some(&at))?.ok_or(RunError::Absent { block: number })?;
    let body = sp_blockchain::Backend::body(&**source, finalized.hash())?;
    let body = body.ok_or(RunError::Absent { block: number })?;
    Ok((finalized, body.encode()))
}

/// The kept files `catalogue` records whose blocks end in `blocks`, each by its kind, first block,
/// range and name; derived index files are excluded.
fn names(catalogue: &Snapshot, blocks: &RangeInclusive<u32>) -> BTreeSet<String> {
    let mut names = BTreeSet::new();
    for entry in catalogue.records() {
        let (kind, from, range) = (entry.kind, entry.from, &entry.record.range);
        let end = match range {
            Range::Snapshot(block) => *block,
            Range::Changes(span) | Range::Segment(span) => *span.end(),
        };
        if !kind.is_derived() && blocks.contains(&end) {
            let name = entry.record.file.name();
            let _ = names.insert(format!("{kind:?} from {from}: {range:?} {name}"));
        }
    }
    names
}

/// The resources of each store: the node's cache and synchronization, and a fixed hasher.
fn resources() -> Resources {
    Resources {
        hasher: SeedableRandomState::fixed(),
        effects: shukuzo_store::sync::issue,
        budgets: Budgets { cache_bytes: CACHE_BYTES, ..Budgets::DEFAULT },
    }
}

/// `work`, adding the process CPU time it took to `spent`.
fn timed<T, F: FnOnce() -> T>(spent: &mut Duration, work: F) -> T {
    let started = cpu();
    let done = work();
    *spent = spent.saturating_add(cpu().saturating_sub(started));
    done
}

/// The larger of `kept` and `candidate` by `size`; `kept` where they are equal.
fn larger<T, S: Ord>(kept: Option<T>, candidate: T, size: fn(&T) -> S) -> T {
    match kept {
        Some(kept) if size(&kept) >= size(&candidate) => kept,
        Some(_) | None => candidate,
    }
}

/// The file at `path`, read up to `limit` bytes.
fn bounded(path: &Path, limit: u64) -> Result<Vec<u8>, RunError> {
    let mut bytes = Vec::new();
    let _ = fs::File::open(path)
        .and_then(|file| file.take(limit).read_to_end(&mut bytes))
        .map_err(|source| RunError::Read { path: path.to_path_buf(), source })?;
    Ok(bytes)
}

/// The size in KiB the process status gives `field`, such as [`PEAK`].
fn status(field: &[u8]) -> Result<u64, RunError> {
    let status = bounded(Path::new(STATUS), STATUS_BYTES)?;
    parse_status(&status, field)
}

/// Returns the size in KiB from the first line starting with `field`, or an error
/// if that line is missing or malformed.
fn parse_status(status: &[u8], field: &[u8]) -> Result<u64, RunError> {
    let lines = status.split(|&byte| byte == b'\n');
    let value = lines.filter_map(|line| line.strip_prefix(field)).next();
    value
        .and_then(|kib| kib.strip_suffix(b"kB"))
        .and_then(|kib| str::from_utf8(kib.trim_ascii()).ok())
        .and_then(|kib| kib.parse().ok())
        .ok_or(RunError::MalformedStatus)
}

/// The process's CPU time.
fn cpu() -> Duration {
    Duration::try_from(rustix::time::clock_gettime(ClockId::ProcessCPUTime))
        .expect("a process's CPU time is not negative")
}

impl Reading {
    /// The process's CPU time, then `clock`.
    fn now(clock: fn() -> Instant) -> Self {
        Self { cpu: cpu(), wall: clock() }
    }
}

impl core::fmt::Display for Figures {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        let Self { ranges, rows, changes, largest, workspace, longest, heaviest, preparations } =
            self;
        write!(f, "{ranges} closed ranges, {rows} rows, {changes} bytes of Changes files")?;
        if let Some(Measured { bytes, blocks }) = largest {
            write!(f, "\nlargest Changes file: {bytes} bytes, blocks {}", Blocks(blocks))?;
        }
        if let Some(Measured { bytes, blocks }) = workspace {
            let budget = replay::REPLAY_BYTES;
            let blocks = Blocks(blocks);
            write!(f, "\nlargest reader workspace: {bytes} of {budget} bytes, blocks {blocks}")?;
        }
        write!(f, "\nblock bound: {} bytes", replay::BLOCK_BYTES)?;
        if let Some(block) = longest {
            write!(f, "\nlargest block in rows: {block}")?;
        }
        if let Some(block) = heaviest {
            write!(f, "\nlargest block in bytes: {block}")?;
        }
        write!(f, "\nruntime preparations: {preparations}")
    }
}

impl core::fmt::Display for Block {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        let Self { number, rows, bytes } = self;
        write!(f, "block {number}, {bytes} bytes in {rows} rows")
    }
}

impl core::fmt::Display for Stages {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        let Self { source, read, trie, commit, close, names, prune } = *self;
        write!(
            f,
            "source {}, read {}, trie {}, commit {}, close {}, names {}, prune {}",
            Seconds(source),
            Seconds(read),
            Seconds(trie),
            Seconds(commit),
            Seconds(close),
            Seconds(names),
            Seconds(prune),
        )
    }
}

impl core::fmt::Display for Blocks<'_> {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        write!(f, "{}..={}", self.0.start(), self.0.end())
    }
}

impl core::fmt::Display for Seconds {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        write!(f, "{}.{:03}", self.0.as_secs(), self.0.subsec_millis())
    }
}

#[cfg(test)]
mod tests;
