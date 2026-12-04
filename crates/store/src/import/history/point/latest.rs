use core::ops::{Bound, RangeInclusive};
use core::{fmt, mem};
use std::sync::Arc;

use shukuzo_core::merkle::{Entry, StorageBytes};
use sp_core::H256;

use crate::StoreError;
use crate::file::{self, Kind, Storage};
use crate::import::cursor;
use crate::import::history::point::{
    self, KeyAt, Limit, bound_key, files, flat_rows, require_boundary, source_boundary, storage,
};
use crate::state::held::{Branch, Cursor, Place, Trie};
use crate::store::view::View;
use crate::store::{Committed, Core};

/// A file of an entry's history and the logical window its versions serve, as a latest-rows
/// reader takes its sources.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LatestSource {
    /// The snapshot or changes file.
    pub kind: Storage,
    /// The blocks the file holds.
    pub physical: RangeInclusive<u32>,
    /// The blocks whose latest versions the file serves.
    pub window: RangeInclusive<u32>,
    /// A block in the window at which the entry became empty, which serves an absence there.
    pub absent: Option<u32>,
}

/// One logical interpretation of physical versions, including a reconstructed snapshot.
struct Recipe {
    kind: Storage,
    physical: RangeInclusive<u32>,
    domain: usize,
    predecessor_absent: Option<u32>,
}

struct Domain {
    point: Option<u32>,
    window: RangeInclusive<u32>,
    absent: Option<u32>,
}

/// Streams the latest rows of one prefix, reading the recipes' physical versions in order.
pub struct LatestRows<C> {
    core: Arc<Core>,
    chain: H256,
    entry: Entry,
    prefix: Vec<u8>,
    from: Bound<Vec<u8>>,
    limit: Limit,
    admit: shukuzo_core::memory::Charge,
    cancelled: C,
    recipes: Vec<Recipe>,
    domains: Vec<Domain>,
    sources: Option<CapturedSources>,
    recipe_bytes: usize,
    output: Output,
    cache: Cache,
    reserved: usize,
    ended: bool,
    pending: Option<file::Row>,
    reads: Vec<cursor::FileReads>,
    /// Protects source selection. A captured client cursor owns its sources after that.
    hold: Option<crate::store::Hold>,
}

impl<C> fmt::Debug for LatestRows<C> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("LatestRows")
            .field("chain", &self.chain)
            .field("prefix", &self.prefix)
            .field("ended", &self.ended)
            .finish_non_exhaustive()
    }
}

struct Descriptor {
    domain: usize,
    blocks: RangeInclusive<u32>,
}

/// The immutable inputs to all batches after the first read binds the recipes.
struct CapturedSources {
    resolved: Vec<Resolved>,
    flat: Option<Arc<View>>,
}

type ResolvedSource = either::Either<crate::pin::Pin<'static>, StateSource>;

enum StateSource {
    Flat,
    /// The held part of the finalized head's state, whose writes the windows select.
    Held(Arc<Branch>),
}

struct Resolved {
    source: ResolvedSource,
    descriptors: Vec<Descriptor>,
}

struct Input<'source> {
    native: Native<'source>,
    /// The source's current row, read ahead of the merge.
    row: Option<file::Row>,
    descriptors: &'source [Descriptor],
    head: Option<Vec<u8>>,
    head_bytes: usize,
}

/// A source of a latest read: the flat rows, the held part or a file's scan.
#[expect(
    clippy::large_enum_variant,
    reason = "the input buffer already owns each source slot; boxing the flat reader allocates on every latest batch"
)]
enum Native<'source> {
    Flat(point::Flat),
    Held(Held<'source>),
    File(Box<File<'source>>),
}

/// The held writes of one trie in key order, each key's oldest first.
struct Held<'source> {
    branch: &'source Branch,
    cursor: Cursor,
    /// The writes still to hand out of the last key read, newest first.
    places: Vec<Place>,
    capacity: usize,
}

/// A file's scan in key order and the logical windows its versions serve.
struct File<'source> {
    identity: crate::File,
    windows: Vec<RangeInclusive<u32>>,
    rows: file::raw::paged::rows::KeyRows<'source>,
    page: std::vec::IntoIter<file::Row>,
    page_capacity: usize,
    pending: Option<file::Row>,
    capacity: usize,
}

/// The file tails a latest read keeps between its batches.
struct Cache {
    tails: Vec<Tail>,
}

/// Where a file's scan stopped: its position, its decoded window and the rows it held.
struct Tail {
    identity: crate::File,
    windows: Vec<RangeInclusive<u32>>,
    position: file::raw::Position,
    decoded: file::raw::Decoded,
    page: std::vec::IntoIter<file::Row>,
    page_capacity: usize,
    pending: Option<file::Row>,
    row: Option<file::Row>,
    capacity: usize,
}

const _: () = assert!(
    size_of::<Tail>()
        <= size_of::<crate::File>()
            + size_of::<Vec<RangeInclusive<u32>>>()
            + size_of::<file::raw::Position>()
            + size_of::<file::raw::Decoded>()
            + size_of::<std::vec::IntoIter<file::Row>>()
            + 2 * size_of::<Option<file::Row>>()
            + 3 * size_of::<usize>(),
    "a tail is its fields and at most one word of padding",
);

impl Tail {
    /// Whether the next batch's reader resumes from this tail instead of seeking its region
    /// again: its reader finished the region, or stopped inside it holding a decoded page.
    fn resumes(&self) -> bool {
        self.position.done() || self.decoded.bytes() != 0
    }

    /// The bytes the tail holds: its page, its decoded window, its windows and its rows.
    fn bytes(&self) -> usize {
        let rows = self.page.as_slice().iter().chain(self.pending.iter());
        self.page_capacity * size_of::<file::Row>()
            + self.decoded.bytes()
            + self.windows.capacity() * size_of::<RangeInclusive<u32>>()
            + rows.chain(self.row.iter()).map(file::Row::capacity).sum::<usize>()
    }
}

impl Cache {
    /// A cache that holds no source's tail.
    const EMPTY: Self = Self { tails: Vec::new() };

    fn bytes(&self) -> usize {
        self.tails.capacity() * size_of::<Tail>()
            + self.tails.iter().map(Tail::bytes).sum::<usize>()
    }

    fn clear(&mut self) {
        self.tails = Vec::new();
    }
}

struct Candidate {
    row: Arc<file::Row>,
    block: u32,
    absent: bool,
}

#[derive(Default)]
struct Slot {
    candidate: Option<Candidate>,
    capacity: usize,
}

/// Where a file's scan resumes: the rows a kept tail held, or none for a fresh scan.
struct Resumed {
    page: std::vec::IntoIter<file::Row>,
    page_capacity: usize,
    pending: Option<file::Row>,
    row: Option<file::Row>,
    capacity: usize,
}

const _: () = assert!(
    size_of::<Resolved>() == size_of::<ResolvedSource>() + size_of::<Vec<Descriptor>>(),
    "a resolved source is its owner and the windows it serves"
);
const _: () = assert!(
    size_of::<Recipe>() == size_of::<Storage>() + 4 * size_of::<usize>(),
    "a recipe is its storage plus a range, a domain index and an optional block in four words",
);
const _: () = assert!(
    size_of::<Domain>() == 7 * size_of::<u32>(),
    "a domain is a range and two optional blocks, with no padding",
);
const _: () = assert!(
    size_of::<Descriptor>() == 3 * size_of::<usize>(),
    "a descriptor is a domain index and a range, padded to three words",
);
const _: () = assert!(
    size_of::<Slot>() == 3 * size_of::<usize>(),
    "a slot is a candidate that uses the row pointer as its niche, and a capacity",
);

enum Output {
    Latest,
    History(Versions),
}

struct Versions {
    absent: Vec<u32>,
    slots: Vec<Slot>,
    position: Position,
}

#[derive(Clone, Copy)]
enum Position {
    Before,
    Present(u32),
    Absent(u32),
}

impl Position {
    fn after(self) -> Option<u32> {
        match self {
            Self::Before => None,
            Self::Present(block) | Self::Absent(block) => Some(block),
        }
    }

    fn before(self, block: u32) -> bool {
        match self {
            Self::Before => true,
            Self::Present(after) | Self::Absent(after) => after < block,
        }
    }
}

impl<C: Fn() -> bool + Sync> LatestRows<C> {
    #[expect(
        clippy::too_many_arguments,
        reason = "the existing history owner supplies explicit logical windows, bounds, admission and cancellation"
    )]
    pub(crate) fn new(
        core: Arc<Core>,
        chain: &H256,
        entry: Entry,
        hold: crate::store::Hold,
        prefix: Vec<u8>,
        limit: Limit,
        mut admit: shukuzo_core::memory::Charge,
        cancelled: C,
        sources: &[LatestSource],
        mut predecessor_absent: impl FnMut(u32) -> Option<u32>,
    ) -> Result<Self, StoreError> {
        let entry_bytes = crate::availability::entry_bytes(&entry)?;
        let bytes = sources
            .len()
            .checked_mul(size_of::<Recipe>() + size_of::<Domain>() + entry_bytes)
            .ok_or(StoreError::SizeOverflow)?;
        crate::finality::admission(&mut admit, bytes)?;
        let mut recipes = Vec::with_capacity(sources.len());
        let mut domains = Vec::with_capacity(sources.len());
        for LatestSource { kind, physical, window, absent } in sources {
            let point =
                if matches!(kind, Storage::Snapshot(_)) { Some(*physical.start()) } else { None };
            let domain = match domains.iter().position(|domain: &Domain| {
                domain.point == point && domain.window == *window && domain.absent == *absent
            }) {
                Some(index) => index,
                None => {
                    domains.push(Domain { point, window: window.clone(), absent: *absent });
                    domains.len() - 1
                }
            };
            recipes.push(Recipe {
                kind: kind.clone(),
                physical: physical.clone(),
                domain,
                predecessor_absent: if matches!(kind, Storage::Snapshot(_)) {
                    predecessor_absent(*physical.start())
                } else {
                    None
                },
            });
        }
        Ok(Self {
            core,
            chain: *chain,
            entry,
            prefix,
            from: Bound::Unbounded,
            limit,
            admit,
            cancelled,
            recipes,
            domains,
            sources: None,
            recipe_bytes: bytes,
            output: Output::Latest,
            cache: Cache::EMPTY,
            reserved: bytes,
            ended: false,
            pending: None,
            reads: Vec::new(),
            hold: Some(hold),
        })
    }

    pub(crate) fn versions(
        mut self,
        points: impl Iterator<Item = u32>,
    ) -> Result<Self, StoreError> {
        let mut bytes =
            self.domains.len().checked_mul(size_of::<Slot>()).ok_or(StoreError::SizeOverflow)?;
        crate::finality::admission(&mut self.admit, bytes)?;
        let mut slots = Vec::with_capacity(self.domains.len());
        slots.resize_with(self.domains.len(), Slot::default);
        let mut absent = Vec::new();
        for point in points {
            file::raw::room(&mut absent, |growth| {
                let wanted = bytes.checked_add(growth).ok_or(StoreError::SizeOverflow)?;
                crate::finality::admission(&mut self.admit, growth)?;
                bytes = wanted;
                Ok(())
            })?;
            absent.push(point);
        }
        self.recipe_bytes = self.recipe_bytes.checked_add(bytes).ok_or(StoreError::SizeOverflow)?;
        self.reserved = self.reserved.checked_add(bytes).ok_or(StoreError::SizeOverflow)?;
        self.output = Output::History(Versions { absent, slots, position: Position::Before });
        Ok(self)
    }

    fn used(&self, output: &[file::Row], output_capacity: usize) -> Result<usize, StoreError> {
        let mut used =
            self.recipe_bytes.checked_add(self.cache.bytes()).ok_or(StoreError::SizeOverflow)?;
        if let Output::History(versions) = &self.output {
            for slot in &versions.slots {
                used = used.checked_add(slot.capacity).ok_or(StoreError::SizeOverflow)?;
            }
        }
        let from = match &self.from {
            Bound::Included(key) | Bound::Excluded(key) => key.capacity(),
            Bound::Unbounded => 0,
        };
        let reads = self
            .reads
            .capacity()
            .checked_mul(size_of::<crate::File>() + 3 * size_of::<u64>())
            .ok_or(StoreError::SizeOverflow)?;
        let rows =
            output_capacity.checked_mul(size_of::<file::Row>()).ok_or(StoreError::SizeOverflow)?;
        used = used.checked_add(from).ok_or(StoreError::SizeOverflow)?;
        used = used.checked_add(reads).ok_or(StoreError::SizeOverflow)?;
        used = used.checked_add(rows).ok_or(StoreError::SizeOverflow)?;
        for row in output {
            used = used.checked_add(row.capacity()).ok_or(StoreError::SizeOverflow)?;
        }
        Ok(used)
    }

    fn admit_used(&mut self, output: &Vec<file::Row>) -> Result<usize, StoreError> {
        let used = self.used(output, output.capacity())?;
        if used > self.reserved {
            crate::finality::admission(&mut self.admit, used - self.reserved)?;
            self.reserved = used;
        }
        Ok(used)
    }

    fn settle(&mut self, inputs: &[Input<'_>]) {
        for input in inputs {
            let Native::File(file) = &input.native else { continue };
            let previous = self
                .reads
                .iter_mut()
                .find(|previous| previous.file == file.identity)
                .expect("physical read counter admitted before opening");
            previous.bytes += file.rows.reads().requested_bytes;
            previous.payloads += file.rows.reads().unit_decodes;
        }
    }

    fn keep_tails(&mut self, inputs: Vec<Input<'_>>) -> Result<(), StoreError> {
        let Ok(()) = self.cache.tails.try_reserve_exact(inputs.len()) else {
            return Err(StoreError::OutOfMemory);
        };
        self.cache.tails.extend(inputs.into_iter().filter_map(tail_of));
        self.cache.tails.retain(|tail| {
            tail_future(tail, &self.from.as_ref().map(Vec::as_slice)) || tail.resumes()
        });
        Ok(())
    }

    fn capture(&mut self) -> Result<(), StoreError> {
        let core = Arc::clone(&self.core);
        let _files_guard = core.files.read();
        self.capture_from(&core.published.load())
    }

    pub(crate) fn capture_from(&mut self, tables: &Committed) -> Result<(), StoreError> {
        let hold = self.hold.as_ref().expect("an unbound cursor has a hold");
        hold.check(&tables.published, hold.block())?;
        let mut used = self.recipe_bytes;
        let resolved = resolve(
            tables,
            self.core.chain.blocks_per_file(),
            &self.chain,
            &self.entry,
            &self.recipes,
            &mut |bytes| {
                point::batch_reserve(bytes, &mut used, &mut self.reserved, &mut self.admit)
            },
            &self.cancelled,
        )?;
        let flat = if resolved
            .iter()
            .any(|part| matches!(part.source, either::Either::Right(StateSource::Flat)))
        {
            Some(Arc::clone(&tables.published.view))
        } else {
            None
        };
        self.sources = Some(CapturedSources { resolved, flat });
        self.recipes = Vec::new();
        self.recipe_bytes = used;
        if matches!(hold, crate::store::Hold::Read(_)) {
            self.hold = None;
        }
        Ok(())
    }

    fn read(&mut self) -> Result<Option<Vec<file::Row>>, StoreError> {
        self.reads.clear();
        if (self.cancelled)() {
            return Ok(None);
        }
        if self.sources.is_none() {
            self.capture()?;
        }
        if let Some(row) = self.pending.take() {
            return Ok(Some(vec![row]));
        }
        let mut output = Vec::new();
        let mut output_bytes = 0;
        let mut used = self.admit_used(&output)?;
        let sources = self.sources.take().expect("the first read captured its sources");
        let mut inputs = input_buffer(sources.resolved.len(), &mut |bytes| {
            point::batch_reserve(bytes, &mut used, &mut self.reserved, &mut self.admit)
        })?;
        let mut merge = Merge {
            flat: sources.flat.as_ref(),
            entry: &self.entry,
            prefix: &self.prefix,
            from: &mut self.from,
            limit: self.limit,
            cancelled: &self.cancelled,
            domains: &self.domains,
            mode: &mut self.output,
            cache: &mut self.cache,
            pending: &mut self.pending,
            reads: &mut self.reads,
            batch: &mut output,
            batch_bytes: &mut output_bytes,
        };
        let result = merge.run(&sources.resolved, &mut inputs, &mut |bytes| {
            point::batch_reserve(bytes, &mut used, &mut self.reserved, &mut self.admit)
        });
        self.settle(&inputs);
        if matches!(result, Ok(true)) {
            self.keep_tails(inputs)?;
        } else {
            self.cache.clear();
        }
        self.sources = Some(sources);
        result.map(|done| if done && !output.is_empty() { Some(output) } else { None })
    }
}

/// The reader fields one merge pass reads and updates while the reservation holds the rest.
struct Merge<'reader, 'published> {
    flat: Option<&'published Arc<View>>,
    entry: &'reader Entry,
    prefix: &'reader [u8],
    from: &'reader mut Bound<Vec<u8>>,
    limit: Limit,
    cancelled: &'reader dyn Fn() -> bool,
    domains: &'reader [Domain],
    mode: &'reader mut Output,
    cache: &'reader mut Cache,
    pending: &'reader mut Option<file::Row>,
    reads: &'reader mut Vec<cursor::FileReads>,
    batch: &'reader mut Vec<file::Row>,
    batch_bytes: &'reader mut usize,
}

impl<'published> Merge<'_, 'published> {
    fn run(
        &mut self,
        resolved: &'published [Resolved],
        inputs: &mut Vec<Input<'published>>,
        reserve: &mut impl FnMut(usize) -> Result<(), StoreError>,
    ) -> Result<bool, StoreError> {
        for part in resolved {
            if (self.cancelled)() {
                return Ok(false);
            }
            let (native, row) = self.open(&part.source, &part.descriptors, reserve)?;
            inputs.push(Input {
                native,
                row,
                descriptors: &part.descriptors,
                head: None,
                head_bytes: 0,
            });
        }
        for input in inputs.iter_mut() {
            input.locate(
                self.entry,
                self.prefix,
                &self.from.as_ref().map(Vec::as_slice),
                reserve,
                self.cancelled,
            )?;
        }
        self.keys(inputs, reserve)
    }

    /// Opens a resolved source, with the row a kept tail held for it.
    fn open(
        &mut self,
        source: &'published ResolvedSource,
        descriptors: &[Descriptor],
        reserve: &mut impl FnMut(usize) -> Result<(), StoreError>,
    ) -> Result<(Native<'published>, Option<file::Row>), StoreError> {
        match source {
            either::Either::Right(StateSource::Flat) => {
                let view = self.flat.expect("a flat source has a captured view");
                let flat = flat_rows(
                    view,
                    self.entry,
                    self.prefix,
                    &self.from.as_ref().map(Vec::as_slice),
                    &Bound::Unbounded,
                    reserve,
                )?;
                Ok((Native::Flat(flat), None))
            }
            either::Either::Right(StateSource::Held(branch)) => {
                Ok((Native::Held(self.held(branch, descriptors, reserve)?), None))
            }
            either::Either::Left(pin) => self.scan(pin, descriptors, reserve),
        }
    }

    /// Opens the held part from the bound. A history batch resumes within the key it stopped at.
    fn held(
        &self,
        branch: &'published Branch,
        descriptors: &[Descriptor],
        reserve: &mut impl FnMut(usize) -> Result<(), StoreError>,
    ) -> Result<Held<'published>, StoreError> {
        let from = match &*self.from {
            Bound::Unbounded => Bound::Included(self.prefix),
            bound @ (Bound::Included(_) | Bound::Excluded(_)) => bound.as_ref().map(Vec::as_slice),
        };
        reserve(Cursor::BYTES)?;
        let (child, _) = storage(self.entry, &[]);
        let cursor = branch.cursor(Trie::of(child), &from);
        let mut held = Held { branch, cursor, places: Vec::new(), capacity: 0 };
        if let (Output::History(versions), Bound::Included(resumed)) = (&*self.mode, from)
            && let Some(after) = versions.position.after()
            && let Some((key, newest)) = held.cursor.write()
            && key == resumed
        {
            held.read_key(newest, after.saturating_add(1), descriptors, reserve)?;
        }
        Ok(held)
    }

    fn scan(
        &mut self,
        pin: &'published crate::pin::Pin<'static>,
        descriptors: &[Descriptor],
        reserve: &mut impl FnMut(usize) -> Result<(), StoreError>,
    ) -> Result<(Native<'published>, Option<file::Row>), StoreError> {
        let windows = file_windows(descriptors, reserve)?;
        let lower = *windows.first().expect("physical source has a descriptor").start();
        let upper = *windows
            .iter()
            .map(RangeInclusive::end)
            .max()
            .expect("physical source has a descriptor");
        reserve(self.prefix.len())?;
        let prefix = Vec::from(self.prefix);
        let identity = pin.file();
        self.count(&identity, reserve)?;
        let workspace = pin.read_bytes()?;
        reserve(workspace)?;
        let mut rows = pin.scan_keys(workspace, lower..=upper, Some(prefix))?;
        let scan_capacity = rows.key_scan_bytes()?;
        reserve(scan_capacity.checked_mul(2).ok_or(StoreError::SizeOverflow)?)?;
        if let Some(after) = bound_key(self.from) {
            reserve(after.len())?;
            let key = Vec::from(after);
            rows.seek_key(self.from.as_ref().map(|_| key));
        }
        self.resume_input(&identity, windows, rows, scan_capacity, reserve)
    }

    fn count(
        &mut self,
        identity: &crate::File,
        reserve: &mut impl FnMut(usize) -> Result<(), StoreError>,
    ) -> Result<(), StoreError> {
        if self.reads.iter().any(|previous| previous.file == *identity) {
            return Ok(());
        }
        file::raw::room(self.reads, reserve)?;
        self.reads.push(cursor::FileReads {
            file: *identity,
            bytes: 0,
            payloads: 0,
            metadata: 0,
            cached: 0,
        });
        Ok(())
    }

    fn resume_input(
        &mut self,
        identity: &crate::File,
        windows: Vec<RangeInclusive<u32>>,
        mut rows: file::raw::paged::rows::KeyRows<'published>,
        scan_capacity: usize,
        reserve: &mut impl FnMut(usize) -> Result<(), StoreError>,
    ) -> Result<(Native<'published>, Option<file::Row>), StoreError> {
        let found = self.cache.tails.iter().position(|tail| tail.identity == *identity);
        #[expect(
            clippy::disallowed_methods,
            reason = "position returned an index below the length"
        )]
        let tail = found.map(|index| self.cache.tails.swap_remove(index));
        let Resumed { page, page_capacity, pending, row, capacity } = match tail {
            Some(tail) => {
                reserve(
                    tail.capacity
                        .saturating_sub(scan_capacity)
                        .checked_mul(2)
                        .ok_or(StoreError::SizeOverflow)?,
                )?;
                rows.resume(&tail.position)?;
                rows.restore_decoded(tail.decoded);
                Resumed {
                    page: tail.page,
                    page_capacity: tail.page_capacity,
                    pending: tail.pending,
                    row: tail.row,
                    capacity: tail.capacity.max(scan_capacity),
                }
            }
            None => Resumed {
                page: Vec::new().into_iter(),
                page_capacity: 0,
                pending: None,
                row: None,
                capacity: scan_capacity,
            },
        };
        let file =
            File { identity: *identity, windows, rows, page, page_capacity, pending, capacity };
        Ok((Native::File(Box::new(file)), row))
    }

    fn keys(
        &mut self,
        inputs: &mut [Input<'published>],
        reserve: &mut impl FnMut(usize) -> Result<(), StoreError>,
    ) -> Result<bool, StoreError> {
        let mut slots = match &*self.mode {
            Output::Latest => {
                reserve(
                    self.domains
                        .len()
                        .checked_mul(3 * size_of::<Slot>())
                        .ok_or(StoreError::SizeOverflow)?,
                )?;
                let mut slots = Vec::with_capacity(self.domains.len());
                slots.resize_with(self.domains.len(), Slot::default);
                slots
            }
            Output::History(_) => Vec::new(),
        };
        let mut position_capacity = 0;
        reserve(size_of::<file::Row>() + 4 * size_of::<usize>())?;
        while let Some(key) = match &*self.from {
            Bound::Included(key) => Some(key.as_slice()),
            Bound::Excluded(_) | Bound::Unbounded => {
                inputs.iter().filter_map(|input| input.head.as_deref()).min()
            }
        } {
            if (self.cancelled)() {
                return Ok(false);
            }
            let bytes = key.len().checked_mul(3).ok_or(StoreError::SizeOverflow)?;
            reserve(bytes.saturating_sub(position_capacity))?;
            position_capacity = position_capacity.max(bytes);
            let key = Vec::from(key);
            if matches!(*self.mode, Output::History(_)) {
                if let Some(done) = self.walk(key, inputs, reserve)? {
                    return Ok(done);
                }
                continue;
            }
            forget(&mut slots);
            if !self.gather(&key, inputs, &mut slots, reserve)? {
                return Ok(false);
            }
            let winner = choose(&mut slots, self.domains)?;
            if (self.cancelled)() {
                return Ok(false);
            }
            *self.from = Bound::Excluded(key);
            if let Some(winner) = winner {
                let mut row = Arc::into_inner(winner.row)
                    .expect("all other current-key candidate owners were released");
                row.block = winner.block;
                if winner.absent {
                    row.delete();
                }
                if !append(row, self.batch, self.batch_bytes, self.pending, self.limit, reserve)? {
                    break;
                }
            }
        }
        Ok(true)
    }

    fn walk(
        &mut self,
        key: Vec<u8>,
        inputs: &mut [Input<'published>],
        reserve: &mut impl FnMut(usize) -> Result<(), StoreError>,
    ) -> Result<Option<bool>, StoreError> {
        let Output::History(versions) = &mut *self.mode else {
            unreachable!("only a history output walks versions");
        };
        loop {
            let row = versions.next(
                &key,
                inputs,
                self.domains,
                self.entry,
                self.prefix,
                reserve,
                self.cancelled,
            )?;
            let Some(row) = row else {
                *self.from = Bound::Excluded(key);
                versions.position = Position::Before;
                forget(&mut versions.slots);
                return Ok(None);
            };
            *self.from = Bound::Included(key.clone());
            if !append(row, self.batch, self.batch_bytes, self.pending, self.limit, reserve)? {
                return Ok(Some(true));
            }
        }
    }

    fn gather(
        &self,
        key: &[u8],
        inputs: &mut [Input<'published>],
        slots: &mut [Slot],
        reserve: &mut impl FnMut(usize) -> Result<(), StoreError>,
    ) -> Result<bool, StoreError> {
        // The open rows supply their candidates before any file payload for this key is decoded.
        for file in [false, true] {
            for input in inputs.iter_mut() {
                if matches!(input.native, Native::File(_)) != file
                    || input.head.as_deref() != Some(key)
                {
                    continue;
                }
                if file {
                    self.take_file(input, key, slots, reserve)?;
                } else {
                    self.take_rows(input, key, slots, reserve)?;
                }
                if (self.cancelled)() {
                    return Ok(false);
                }
            }
        }
        Ok(true)
    }

    fn take_file(
        &self,
        input: &mut Input<'_>,
        key: &[u8],
        slots: &mut [Slot],
        reserve: &mut impl FnMut(usize) -> Result<(), StoreError>,
    ) -> Result<(), StoreError> {
        while let Some(row) = input.take_key(key, self.entry, reserve, self.cancelled)? {
            consider(row, input.descriptors.iter(), self.domains, slots, reserve)?;
        }
        input.locate(self.entry, self.prefix, &Bound::Excluded(key), reserve, self.cancelled)
    }

    fn take_rows(
        &self,
        input: &mut Input<'_>,
        key: &[u8],
        slots: &mut [Slot],
        reserve: &mut impl FnMut(usize) -> Result<(), StoreError>,
    ) -> Result<(), StoreError> {
        while input.row.as_ref().is_some_and(|row| row.key() == key) {
            let row = input.row.take().expect("the mutable source holds the selected key");
            consider(row, input.descriptors.iter(), self.domains, slots, reserve)?;
            input.advance(self.entry, self.prefix, reserve, self.cancelled)?;
            if (self.cancelled)() {
                return Ok(());
            }
        }
        input.locate(self.entry, self.prefix, &Bound::Excluded(key), reserve, self.cancelled)
    }
}

fn input_buffer<'published>(
    count: usize,
    reserve: &mut impl FnMut(usize) -> Result<(), StoreError>,
) -> Result<Vec<Input<'published>>, StoreError> {
    reserve(
        count
            .checked_mul(3 * (size_of::<Input<'static>>() + size_of::<Tail>()))
            .ok_or(StoreError::SizeOverflow)?,
    )?;
    let mut inputs = Vec::new();
    let Ok(()) = inputs.try_reserve_exact(count) else { return Err(StoreError::OutOfMemory) };
    Ok(inputs)
}

fn file_windows(
    descriptors: &[Descriptor],
    reserve: &mut impl FnMut(usize) -> Result<(), StoreError>,
) -> Result<Vec<RangeInclusive<u32>>, StoreError> {
    let mut windows = Vec::new();
    reserve(
        descriptors
            .len()
            .checked_mul(3 * size_of::<RangeInclusive<u32>>())
            .ok_or(StoreError::SizeOverflow)?,
    )?;
    let Ok(()) = windows.try_reserve_exact(descriptors.len()) else {
        return Err(StoreError::OutOfMemory);
    };
    windows.extend(descriptors.iter().map(|descriptor| descriptor.blocks.clone()));
    windows.sort_unstable_by_key(|range| (*range.start(), *range.end()));
    windows.dedup();
    Ok(windows)
}

fn forget(slots: &mut [Slot]) {
    for slot in slots {
        slot.candidate = None;
    }
}

fn choose(slots: &mut [Slot], domains: &[Domain]) -> Result<Option<Candidate>, StoreError> {
    let mut winner: Option<Candidate> = None;
    // reason: `slots` holds one slot for each of `domains`.
    for (slot, domain) in slots.iter_mut().zip(domains) {
        let Some(mut candidate) = slot.candidate.take() else { continue };
        if let Some(point) = domain.point {
            if file::storage(candidate.row.payload())?.is_none() {
                continue;
            }
            let Some((block, absent)) = eligible(domain, point) else { continue };
            candidate.block = block;
            candidate.absent = absent;
        }
        if winner.as_ref().is_none_or(|winner| candidate.block >= winner.block) {
            winner = Some(candidate);
        }
    }
    Ok(winner)
}

fn tail_of(input: Input<'_>) -> Option<Tail> {
    let Native::File(file) = input.native else { return None };
    let File { identity, windows, mut rows, page, page_capacity, pending, capacity } = *file;
    let position = rows.position();
    // A finished reader decodes nothing more.
    let decoded = if position.done() { file::raw::Decoded::default() } else { rows.take_decoded() };
    Some(Tail {
        identity,
        windows,
        position,
        decoded,
        page,
        page_capacity,
        pending,
        row: input.row,
        capacity,
    })
}

fn tail_future(tail: &Tail, from: &Bound<&[u8]>) -> bool {
    if matches!(from, Bound::Included(_)) {
        return true;
    }
    tail.row
        .iter()
        .chain(tail.pending.iter())
        .chain(tail.page.as_slice().iter())
        .any(|row| kept(row.key(), from))
}

fn kept(row_key: &[u8], from: &Bound<&[u8]>) -> bool {
    match *from {
        Bound::Unbounded => true,
        Bound::Included(key) => row_key >= key,
        Bound::Excluded(key) => row_key > key,
    }
}

fn reads_directly(descriptor: &Descriptor, domains: &[Domain], block: u32) -> bool {
    let domain = domains.get(descriptor.domain).expect("a descriptor names a domain");
    domain.point.is_none() && descriptor.blocks.contains(&block) && domain.window.contains(&block)
}

/// Grows the key memory a head holds, `head_bytes`, to four times a key of `bytes`, reserving the
/// growth.
fn key_memory(
    bytes: usize,
    head_bytes: &mut usize,
    reserve: &mut impl FnMut(usize) -> Result<(), StoreError>,
) -> Result<(), StoreError> {
    let bytes = bytes.checked_mul(4).ok_or(StoreError::SizeOverflow)?;
    if bytes > *head_bytes {
        reserve(bytes - *head_bytes)?;
        *head_bytes = bytes;
    }
    Ok(())
}

fn serves(native: &Native<'_>, block: u32) -> bool {
    let Native::File(file) = native else { return true };
    file.windows.iter().any(|window| window.contains(&block))
}

fn append(
    row: file::Row,
    output: &mut Vec<file::Row>,
    bytes: &mut usize,
    pending: &mut Option<file::Row>,
    limit: Limit,
    reserve: &mut impl FnMut(usize) -> Result<(), StoreError>,
) -> Result<bool, StoreError> {
    reserve(3 * size_of::<file::Row>() + row.capacity())?;
    let length = row.bytes();
    if !output.is_empty() && bytes.saturating_add(length) > limit.bytes {
        *pending = Some(row);
        return Ok(false);
    }
    *bytes = bytes.checked_add(length).ok_or(StoreError::SizeOverflow)?;
    output.push(row);
    Ok(output.len() < limit.rows && *bytes < limit.bytes)
}

impl Versions {
    #[expect(
        clippy::too_many_arguments,
        reason = "version heads borrow the same admission, cancellation and logical domains as latest selection"
    )]
    fn next(
        &mut self,
        key: &[u8],
        inputs: &mut [Input<'_>],
        domains: &[Domain],
        entry: &Entry,
        prefix: &[u8],
        reserve: &mut impl FnMut(usize) -> Result<(), StoreError>,
        cancelled: &dyn Fn() -> bool,
    ) -> Result<Option<file::Row>, StoreError> {
        loop {
            if cancelled() {
                return Ok(None);
            }
            let scope = Scope { entry, prefix };
            read_heads(inputs, key, &scope, reserve, cancelled)?;
            let physical = inputs
                .iter()
                .filter_map(|input| input.row.as_ref())
                .filter(|row| row.key() == key)
                .map(|row| row.block)
                .min();
            let snapshot = domains
                .iter()
                .filter_map(|domain| domain.point)
                .filter(|point| self.position.before(*point))
                .min();
            let absent = self
                .absent
                .get(self.absent.partition_point(|point| !self.position.before(*point)))
                .copied();
            let Some(block) = physical.into_iter().chain(snapshot).chain(absent).min() else {
                return Ok(None);
            };
            let output = self.take_block(
                inputs,
                &KeyAt { key, block },
                domains,
                &scope,
                reserve,
                cancelled,
            )?;
            if !self.position.before(block) {
                continue;
            }
            let output = self.present(key, domains, block, absent, output, reserve)?;
            if output.is_some() {
                return Ok(output);
            }
        }
    }

    fn take_block(
        &mut self,
        inputs: &mut [Input<'_>],
        at: &KeyAt<'_>,
        domains: &[Domain],
        scope: &Scope<'_>,
        reserve: &mut impl FnMut(usize) -> Result<(), StoreError>,
        cancelled: &dyn Fn() -> bool,
    ) -> Result<Option<file::Row>, StoreError> {
        let KeyAt { key, block } = *at;
        let Scope { entry, prefix } = *scope;
        let mut output = None;
        for input in inputs.iter_mut() {
            let Some(row) = input.row.take_if(|row| row.key() == key && row.block == block) else {
                continue;
            };
            let direct = self.position.before(block)
                && output.is_none()
                && input
                    .descriptors
                    .iter()
                    .any(|descriptor| reads_directly(descriptor, domains, block));
            let snapshots = input.descriptors.iter().filter(|descriptor| {
                domains
                    .get(descriptor.domain)
                    .expect("a descriptor names a domain")
                    .point
                    .is_some_and(|point| self.position.before(point))
            });
            let has_snapshots = snapshots.clone().next().is_some();
            if has_snapshots && direct {
                reserve(size_of::<file::Row>() + row.key().len() + row.payload().len())?;
                output = Some(row.clone());
            }
            if has_snapshots {
                consider(row, snapshots, domains, &mut self.slots, reserve)?;
            } else if direct {
                output = Some(row);
            }
            if matches!(input.native, Native::File(_)) {
                continue;
            }
            input.advance(entry, prefix, reserve, cancelled)?;
            input.locate(entry, prefix, &Bound::Included(key), reserve, cancelled)?;
        }
        Ok(output)
    }

    fn present(
        &mut self,
        key: &[u8],
        domains: &[Domain],
        block: u32,
        absent: Option<u32>,
        mut output: Option<file::Row>,
        reserve: &mut impl FnMut(usize) -> Result<(), StoreError>,
    ) -> Result<Option<file::Row>, StoreError> {
        // reason: `slots` holds one slot for each of `domains`.
        for (slot, domain) in
            self.slots.iter_mut().zip(domains).filter(|(_, domain)| domain.point == Some(block))
        {
            if let Some(candidate) = slot.candidate.take()
                && domain.window.contains(&block)
                && file::storage(candidate.row.payload())?.is_some()
                && output.is_none()
            {
                reserve(
                    size_of::<file::Row>()
                        + candidate.row.key().len()
                        + candidate.row.payload().len(),
                )?;
                let mut row = (*candidate.row).clone();
                row.block = block;
                output = Some(row);
            }
        }
        if output.is_none()
            && absent == Some(block)
            && matches!(self.position, Position::Present(_))
        {
            reserve(size_of::<file::Row>() + key.len() + 1)?;
            output = Some(file::raw::storage(key, block, None, key.len() + 1)?);
        }
        let present = match output.as_ref() {
            Some(row) => *row.payload().first().expect("a stored payload has a tag byte") != 0,
            None => matches!(self.position, Position::Present(_)),
        };
        self.position = if present { Position::Present(block) } else { Position::Absent(block) };
        Ok(output)
    }
}

/// What a walk of a key's versions reads.
#[derive(Clone, Copy)]
struct Scope<'scope> {
    /// The entry read.
    entry: &'scope Entry,
    /// The prefix every key read starts with.
    prefix: &'scope [u8],
}

fn read_heads(
    inputs: &mut [Input<'_>],
    key: &[u8],
    scope: &Scope<'_>,
    reserve: &mut impl FnMut(usize) -> Result<(), StoreError>,
    cancelled: &dyn Fn() -> bool,
) -> Result<(), StoreError> {
    let Scope { entry, prefix } = *scope;
    for input in inputs.iter_mut().filter(|input| input.head.as_deref() == Some(key)) {
        if !matches!(input.native, Native::File(_)) {
            continue;
        }
        if let Some(row) = input.take_key(key, entry, reserve, cancelled)? {
            input.row = Some(row);
        } else {
            input.locate(entry, prefix, &Bound::Excluded(key), reserve, cancelled)?;
        }
    }
    Ok(())
}

fn consider<'descriptors>(
    row: file::Row,
    descriptors: impl Iterator<Item = &'descriptors Descriptor> + Clone,
    domains: &[Domain],
    slots: &mut [Slot],
    reserve: &mut impl FnMut(usize) -> Result<(), StoreError>,
) -> Result<(), StoreError> {
    // The Arc header and all live per-domain row capacities are admitted before
    // sharing this current-key row; no page or key map is kept.
    let mut selected = false;
    for descriptor in descriptors.clone() {
        if !descriptor.blocks.contains(&row.block) {
            continue;
        }
        let domain = domains.get(descriptor.domain).expect("a descriptor names a domain");
        let version = match domain.point {
            Some(_) => Some((row.block, false)),
            None => eligible(domain, row.block),
        };
        let Some((block, _)) = version else { continue };
        let slot = slots.get_mut(descriptor.domain).expect("a descriptor names a slot");
        if slot
            .candidate
            .as_ref()
            .is_some_and(|candidate| (candidate.block, candidate.row.block) > (block, row.block))
        {
            continue;
        }
        let capacity = row
            .capacity()
            .checked_add(size_of::<file::Row>() + 4 * size_of::<usize>())
            .ok_or(StoreError::SizeOverflow)?;
        if capacity > slot.capacity {
            reserve(capacity - slot.capacity)?;
            slot.capacity = capacity;
        }
        selected = true;
    }
    if selected {
        let shared = Arc::new(row);
        for descriptor in descriptors {
            if !descriptor.blocks.contains(&shared.block) {
                continue;
            }
            let domain = domains.get(descriptor.domain).expect("a descriptor names a domain");
            let version = match domain.point {
                Some(_) => Some((shared.block, false)),
                None => eligible(domain, shared.block),
            };
            let Some((block, absent)) = version else { continue };
            let slot = slots.get_mut(descriptor.domain).expect("a descriptor names a slot");
            if slot.candidate.as_ref().is_some_and(|candidate| {
                (candidate.block, candidate.row.block) > (block, shared.block)
            }) {
                continue;
            }
            slot.candidate = Some(Candidate { row: Arc::clone(&shared), block, absent });
        }
    }
    Ok(())
}

fn eligible(domain: &Domain, block: u32) -> Option<(u32, bool)> {
    if let Some(absent) =
        domain.absent.filter(|absent| *absent > block && domain.window.contains(absent))
    {
        Some((absent, true))
    } else if domain.window.contains(&block) {
        Some((block, false))
    } else {
        None
    }
}

fn add(
    resolved: &mut Vec<Resolved>,
    source: ResolvedSource,
    descriptor: Descriptor,
    reserve: &mut impl FnMut(usize) -> Result<(), StoreError>,
) -> Result<(), StoreError> {
    let existing = resolved.iter().position(|previous| match (&previous.source, &source) {
        (either::Either::Right(StateSource::Flat), either::Either::Right(StateSource::Flat))
        | (
            either::Either::Right(StateSource::Held(_)),
            either::Either::Right(StateSource::Held(_)),
        ) => true,
        (either::Either::Left(left), either::Either::Left(right)) => left.file() == right.file(),
        _ => false,
    });
    let index = match existing {
        Some(index) => index,
        None => {
            file::raw::room(resolved, &mut *reserve)?;
            resolved.push(Resolved { source, descriptors: Vec::new() });
            resolved.len() - 1
        }
    };
    let target = resolved.get_mut(index).expect("the index was just found or pushed");
    file::raw::room(&mut target.descriptors, reserve)?;
    target.descriptors.push(descriptor);
    Ok(())
}

/// The newest held part within this capture's scope as a source.
fn held_source(committed: &Committed) -> ResolvedSource {
    either::Either::Right(StateSource::Held(Arc::clone(committed.held_tip())))
}

fn resolve(
    committed: &Committed,
    blocks_per_file: u32,
    chain: &H256,
    entry: &Entry,
    recipes: &[Recipe],
    reserve: &mut impl FnMut(usize) -> Result<(), StoreError>,
    cancelled: &dyn Fn() -> bool,
) -> Result<Vec<Resolved>, StoreError> {
    let published = &committed.published;
    let mut resolved = Vec::new();
    for scope in recipes {
        let domain = scope.domain;
        if cancelled() {
            break;
        }
        reserve(
            crate::availability::entry_bytes(entry)?
                .checked_mul(4)
                .ok_or(StoreError::SizeOverflow)?,
        )?;
        let snapshot = matches!(scope.kind, Storage::Snapshot(_));
        let kind =
            (Kind::Storage(scope.kind.clone()), if snapshot { *scope.physical.start() } else { 0 });
        let mut floor = u64::from(*scope.physical.start());
        while floor <= u64::from(*scope.physical.end()) {
            if cancelled() {
                break;
            }
            reserve(
                crate::availability::entry_bytes(entry)?
                    .checked_mul(3)
                    .ok_or(StoreError::SizeOverflow)?,
            )?;
            let from = u32::try_from(floor).expect("the floor stays within the physical range");
            let Some((source, range)) = cursor::source(
                &kind,
                &scope.physical,
                from,
                crate::import::Direction::Forward,
                published,
            ) else {
                break;
            };
            match source {
                cursor::Source::File { kind: file_kind, record } => add(
                    &mut resolved,
                    either::Either::Left(record.held(chain, &file_kind).owned()),
                    Descriptor { domain, blocks: range.clone() },
                    reserve,
                )?,
                cursor::Source::Generation(_) => add(
                    &mut resolved,
                    held_source(committed),
                    Descriptor { domain, blocks: range.clone() },
                    reserve,
                )?,
                cursor::Source::Snapshot => add_snapshot(
                    &mut resolved,
                    scope,
                    committed,
                    chain,
                    entry,
                    blocks_per_file,
                    reserve,
                )?,
                cursor::Source::Bodies => {
                    unreachable!("latest storage constructor excludes bodies")
                }
            }
            floor = u64::from(*range.end()) + 1;
        }
    }
    Ok(resolved)
}

fn add_snapshot(
    resolved: &mut Vec<Resolved>,
    scope: &Recipe,
    committed: &Committed,
    chain: &H256,
    entry: &Entry,
    blocks_per_file: u32,
    reserve: &mut impl FnMut(usize) -> Result<(), StoreError>,
) -> Result<(), StoreError> {
    let published = &committed.published;
    let domain = scope.domain;
    let point = *scope.physical.start();
    let (flat, boundary) = source_boundary(published, entry, point, scope.predecessor_absent);
    require_boundary(boundary, point)?;
    if flat && scope.predecessor_absent.is_none_or(|absent| absent <= published.drained()) {
        add(
            resolved,
            either::Either::Right(StateSource::Flat),
            Descriptor { domain, blocks: published.drained()..=published.drained() },
            reserve,
        )?;
    }
    // reason: a snapshot at the boundary is merged unless the flat rows hold it.
    let snapshot = boundary.filter(|_| !flat).and_then(|at| {
        published
            .catalogue
            .row(&(Kind::Storage(Storage::Snapshot(entry.clone())), at))
            .map(|(key, held)| point::Catalogued { key, held })
    });
    files(
        published,
        entry,
        point,
        snapshot,
        boundary,
        blocks_per_file,
        |kind, _, record, lower, _| {
            let blocks = lower.max(*record.record().range.blocks().start())
                ..=point.min(*record.record().range.blocks().end());
            if !blocks.is_empty() {
                reserve(crate::availability::entry_bytes(entry)?)?;
                add(
                    resolved,
                    either::Either::Left(record.held(chain, kind).owned()),
                    Descriptor { domain, blocks },
                    reserve,
                )?;
            }
            Ok(())
        },
    )?;
    let first = match boundary {
        Some(boundary) => boundary.max(published.drained()).saturating_add(1),
        None => published.drained().saturating_add(1),
    };
    if first <= point {
        let blocks = first..=point;
        add(resolved, held_source(committed), Descriptor { domain, blocks }, reserve)?;
    }
    Ok(())
}

impl Input<'_> {
    fn buffered(&mut self, from: &Bound<&[u8]>) {
        let Native::File(file) = &mut self.native else { return };
        loop {
            if let Some(row) = self.row.as_ref() {
                if kept(row.key(), from) {
                    return;
                }
                self.row = None;
            }
            self.row = file.pending.take().or_else(|| file.page.next());
            if self.row.is_none() {
                return;
            }
        }
    }

    fn locate(
        &mut self,
        entry: &Entry,
        prefix: &[u8],
        from: &Bound<&[u8]>,
        reserve: &mut impl FnMut(usize) -> Result<(), StoreError>,
        cancelled: &dyn Fn() -> bool,
    ) -> Result<(), StoreError> {
        if !matches!(self.native, Native::File(_)) {
            if self.row.is_none() {
                self.advance(entry, prefix, reserve, cancelled)?;
            }
        } else {
            self.buffered(from);
        }
        let active = self.row.as_ref().filter(|row| serves(&self.native, row.block));
        if let Some(row) = active {
            key_memory(row.key().len(), &mut self.head_bytes, reserve)?;
            self.head = Some(Vec::from(row.key()));
            return Ok(());
        }
        let Native::File(file) = &mut self.native else {
            self.head = None;
            return Ok(());
        };
        self.head = file.rows.key_in(
            &file.windows,
            from,
            &mut |bytes| key_memory(bytes, &mut self.head_bytes, reserve),
            cancelled,
        )?;
        if matches!((entry, self.head.as_ref()),
            (Entry::Main(wanted), Some(key)) if *wanted != Entry::of(key))
        {
            self.head = None;
        }
        Ok(())
    }

    fn take_key(
        &mut self,
        key: &[u8],
        entry: &Entry,
        reserve: &mut impl FnMut(usize) -> Result<(), StoreError>,
        cancelled: &dyn Fn() -> bool,
    ) -> Result<Option<file::Row>, StoreError> {
        loop {
            if cancelled() {
                return Ok(None);
            }
            self.buffered(&Bound::Included(key));
            if let Some(row) = self.row.as_ref() {
                if row.key() > key {
                    return Ok(None);
                }
                let active = serves(&self.native, row.block);
                let taken = self.row.take().expect("the buffered row was just observed");
                if active {
                    return Ok(Some(taken));
                }
                continue;
            }
            let Native::File(file) = &mut self.native else { return Ok(None) };
            let next = file.rows.key_in(
                &file.windows,
                &Bound::Included(key),
                &mut |bytes| key_memory(bytes, &mut self.head_bytes, reserve),
                cancelled,
            )?;
            let Some(next) = next else { return Ok(None) };
            if next != key {
                return Ok(None);
            }
            let Some(required) = file.rows.required_in(&file.windows, cancelled)? else {
                return Ok(None);
            };
            if required > file.capacity {
                reserve(
                    (required - file.capacity).checked_mul(2).ok_or(StoreError::SizeOverflow)?,
                )?;
                file.capacity = required;
            }
            file.page = Vec::new().into_iter();
            file.page_capacity = 0;
            let Some(mut decoded) = file.rows.read(required)? else {
                return Err(StoreError::MalformedPage);
            };
            if let Entry::Main(wanted) = entry {
                decoded.retain(|row| *wanted == Entry::of(row.key()));
            }
            file.page_capacity = decoded.capacity();
            file.page = decoded.into_iter();
        }
    }

    fn advance(
        &mut self,
        entry: &Entry,
        prefix: &[u8],
        reserve: &mut impl FnMut(usize) -> Result<(), StoreError>,
        cancelled: &dyn Fn() -> bool,
    ) -> Result<(), StoreError> {
        match &mut self.native {
            // reason: a file's rows are buffered by key, never advanced one by one.
            Native::File(_) => {
                unreachable!("file payloads follow a globally selected metadata key")
            }
            Native::Held(held) => {
                self.row = held.next(entry, prefix, self.descriptors, reserve, cancelled)?;
                Ok(())
            }
            Native::Flat(flat) => {
                flat.advance::<file::Row>(entry, prefix, point::Provenance::Reported, 0)?;
                // reason: this cursor hands out every flat row it walks; only the point merge
                // leaves a losing row's value unread.
                if flat.head().is_some() {
                    self.row = Some(flat.take(reserve)?);
                }
                Ok(())
            }
        }
    }
}

impl Held<'_> {
    /// Takes the writes of the cursor's key from `newest` back to block `first` that a window
    /// selects, and moves the cursor past the key.
    fn read_key(
        &mut self,
        newest: Place,
        first: u32,
        descriptors: &[Descriptor],
        reserve: &mut impl FnMut(usize) -> Result<(), StoreError>,
    ) -> Result<(), StoreError> {
        for place in self.branch.history(newest, first) {
            if descriptors.iter().any(|descriptor| descriptor.blocks.contains(&place.number())) {
                file::raw::room(&mut self.places, &mut *reserve)?;
                self.places.push(place);
            }
        }
        self.cursor.advance();
        Ok(())
    }

    /// The next write of the entry that a window selects, or none past the entry's last or once
    /// the read is cancelled.
    fn next(
        &mut self,
        entry: &Entry,
        prefix: &[u8],
        descriptors: &[Descriptor],
        reserve: &mut impl FnMut(usize) -> Result<(), StoreError>,
        cancelled: &dyn Fn() -> bool,
    ) -> Result<Option<file::Row>, StoreError> {
        let first = descriptors.iter().map(|descriptor| *descriptor.blocks.start()).min();
        let first = first.expect("a resolved source has a descriptor");
        loop {
            if cancelled() {
                return Ok(None);
            }
            if let Some(place) = self.places.pop() {
                let changes = self.branch.changes(place);
                let key = changes.storage_key(place.item());
                let value = crate::generation::value(changes, place.item());
                let payload = match &value {
                    Some(StorageBytes { hashed: _, bytes }) => 5 + bytes.len(),
                    None => 1,
                };
                let required = key
                    .len()
                    .checked_mul(3)
                    .and_then(|bytes| bytes.checked_add(payload))
                    .ok_or(StoreError::SizeOverflow)?;
                if required > self.capacity {
                    reserve(required - self.capacity)?;
                    self.capacity = required;
                }
                return file::raw::storage(key, place.number(), value, required).map(Some);
            }
            let Some((key, newest)) = self.cursor.write() else { return Ok(None) };
            if !key.starts_with(prefix)
                || matches!(entry, Entry::Main(main) if *main != Entry::of(key))
            {
                return Ok(None);
            }
            self.read_key(newest, first, descriptors, reserve)?;
        }
    }
}

impl<C: Fn() -> bool + Sync> Iterator for LatestRows<C> {
    type Item = (Result<Vec<file::Row>, StoreError>, Vec<cursor::FileReads>);
    fn next(&mut self) -> Option<Self::Item> {
        if self.ended {
            return None;
        }
        let result = self.read();
        point::batch(&mut self.ended, result, mem::take(&mut self.reads))
    }
}

#[cfg(test)]
mod tests {
    use core::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use std::path::Path;
    use std::sync::Arc;

    use shukuzo_core::merkle::{Entry, StorageBytes};

    use crate::Store;
    use crate::file::{self, Kind, Storage};
    use crate::import::history::point::{self, latest::LatestRows, latest::LatestSource};

    fn store(path: &Path) -> Arc<Store> {
        Store::open(
            path,
            crate::chain::tests::chain(&[shukuzo_test_support::spec::small_genesis()]),
            Vec::new(),
            Some(crate::pruning::Pruning::default()),
            crate::Resources {
                hasher: crate::SeedableRandomState::fixed(),
                pools: crate::store::tests::pools(),
                budgets: crate::Budgets {
                    cache_bytes: 0,
                    open_files: crate::store::tests::OPEN_FILES,
                },
            },
            None,
            &crate::testing::RANDOMNESS,
        )
        .unwrap()
    }

    #[test]
    fn owned_cancellation_stops_at_the_same_key_as_borrowed_cancellation() {
        fn read<C: Fn() -> bool + Sync>(
            store: &Store,
            prefix: Vec<u8>,
            cancelled: C,
        ) -> LatestRows<C> {
            let entry = Entry::Main(Entry::of(&prefix).into_owned());
            LatestRows::new(
                Arc::clone(store.core()),
                &store.chain().genesis_hash(),
                entry.clone(),
                crate::store::Hold::Work(store.core().lease(1)),
                prefix,
                point::Limit { rows: 1, bytes: 32 << 10 },
                shukuzo_core::memory::Charge::default(),
                cancelled,
                &[LatestSource {
                    kind: Storage::Snapshot(entry),
                    physical: 1..=1,
                    window: 1..=1,
                    absent: None,
                }],
                |_| None,
            )
            .unwrap()
        }

        let directory = shukuzo_test_utils::directory::scratch();
        let store = store(directory.path());
        let prefix = vec![7; 32];
        let entry = Entry::Main(Entry::of(&prefix).into_owned());
        let kind = Kind::Storage(Storage::Snapshot(entry));
        let range = file::Range::Snapshot(1);
        let rows = (0..3)
            .map(|suffix| {
                file::raw::storage(
                    &[prefix.as_slice(), &[suffix]].concat(),
                    1,
                    Some(StorageBytes::inline(&[suffix])),
                    1024,
                )
                .unwrap()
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

        let borrowed = AtomicBool::new(false);
        let owned = Arc::new(AtomicBool::new(false));
        let cancellation = Arc::clone(&owned);
        let mut first = read(&store, prefix.clone(), || borrowed.load(Ordering::Relaxed));
        let mut second = read(&store, prefix, move || cancellation.load(Ordering::Relaxed));
        let (first_rows, _) = first.next().unwrap();
        let (second_rows, _) = second.next().unwrap();
        assert_eq!(first_rows.unwrap(), rows[..1]);
        assert_eq!(second_rows.unwrap(), rows[..1]);
        borrowed.store(true, Ordering::Relaxed);
        owned.store(true, Ordering::Relaxed);
        assert!(first.next().is_none());
        assert!(second.next().is_none());
        drop(second);
        assert_eq!(Arc::strong_count(&owned), 1);
    }

    #[test]
    fn selected_history_keeps_window_seeds_and_absence_distinct() {
        let directory = shukuzo_test_utils::directory::scratch();
        let store = store(directory.path());
        let prefix = vec![7; 32];
        let entry = Entry::Main(Entry::of(&prefix).into_owned());
        let key = |suffix| [prefix.as_slice(), &[suffix]].concat();
        let row = |suffix, block| {
            file::raw::storage(&key(suffix), block, Some(StorageBytes::inline(&[suffix])), 1024)
                .unwrap()
        };
        let mut published = store.core().facts();
        for (storage, range, bounds, rows) in [
            (
                Storage::Snapshot(entry.clone()),
                file::Range::Snapshot(1),
                (1, 1),
                vec![row(1, 1), row(2, 1)],
            ),
            (Storage::Changes(entry.clone()), file::Range::Changes(2..=5), (2, 5), vec![row(1, 5)]),
            (Storage::Snapshot(entry.clone()), file::Range::Snapshot(8), (8, 8), vec![row(2, 8)]),
            (
                Storage::Changes(entry.clone()),
                file::Range::Changes(9..=10),
                (9, 10),
                vec![row(3, 9)],
            ),
        ] {
            let kind = Kind::Storage(storage);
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
                    &(kind, bounds.0),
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
        for absent in [None, Some(8), Some(10)] {
            let query = crate::store::tests::budget();
            let admit = query.charge(0).unwrap();
            let cancelled = || false;
            let seed = if absent == Some(8) { 1 } else { 8 };
            let mut cursor = LatestRows::new(
                Arc::clone(store.core()),
                &store.chain().genesis_hash(),
                entry.clone(),
                crate::store::Hold::Work(store.core().lease(10)),
                prefix.clone(),
                point::Limit { rows: 1, bytes: 32 << 10 },
                admit,
                &cancelled,
                &[
                    LatestSource {
                        kind: Storage::Snapshot(entry.clone()),
                        physical: 1..=1,
                        window: 1..=5,
                        absent: None,
                    },
                    LatestSource {
                        kind: Storage::Changes(entry.clone()),
                        physical: 2..=5,
                        window: 1..=5,
                        absent: None,
                    },
                    LatestSource {
                        kind: Storage::Snapshot(entry.clone()),
                        physical: seed..=seed,
                        window: 9..=10,
                        absent,
                    },
                    LatestSource {
                        kind: Storage::Changes(entry.clone()),
                        physical: 9..=10,
                        window: 9..=10,
                        absent,
                    },
                ],
                |_| None,
            )
            .unwrap();
            let mut actual = Vec::new();
            let mut payloads = 0;
            for (rows, reads) in &mut cursor {
                actual.extend(rows.unwrap());
                payloads += reads.iter().map(|read| read.payloads).sum::<u64>();
            }
            assert_eq!(actual.len(), 3);
            assert_eq!(
                actual[0],
                row(1, 5),
                "a snapshot omission or pre-window absence cannot erase a compatible-window winner"
            );
            if absent == Some(10) {
                assert_eq!(actual[1].block, 10);
                assert_eq!(actual[2].block, 10);
                assert_eq!(file::storage(actual[1].payload()).unwrap(), None);
                assert_eq!(file::storage(actual[2].payload()).unwrap(), None);
            } else {
                assert_eq!(
                    actual[1],
                    row(2, 1),
                    "a pre-window seed and absence marker are filtered before the global winner"
                );
                assert_eq!(actual[2], row(3, 9));
            }
            assert_eq!(
                payloads,
                if seed == 1 { 3 } else { 4 },
                "each selected source decodes its one page once: later batches resume on the \
                 carried page"
            );
            drop(cursor);

            assert_eq!(query.remaining_shared(), query.limit());
        }
    }

    #[test]
    fn selected_history_checks_cancellation_between_key_continuations() {
        let directory = shukuzo_test_utils::directory::scratch();
        // reason: one changes file of 1,024 versions lies inside one file range.
        let store = Store::open(
            directory.path(),
            crate::chain::tests::chain_with_blocks_per_file(
                &[shukuzo_test_support::spec::small_genesis()],
                2048,
            ),
            Vec::new(),
            Some(crate::pruning::Pruning::default()),
            crate::Resources {
                hasher: crate::SeedableRandomState::fixed(),
                pools: crate::store::tests::pools(),
                budgets: crate::Budgets {
                    cache_bytes: 0,
                    open_files: crate::store::tests::OPEN_FILES,
                },
            },
            None,
            &crate::testing::RANDOMNESS,
        )
        .unwrap();
        let key = vec![7; 32];
        let entry = Entry::Main(Entry::of(&key).into_owned());
        let kind = Kind::Storage(Storage::Changes(entry.clone()));
        let range = file::Range::Changes(1..=1024);
        // 200-byte values put the run's 1,024 versions on value pages, which the key's
        // continuations decode one after another.
        let value = [5; 200];
        let rows = (1..=1024)
            .map(|block| {
                file::raw::storage(&key, block, Some(StorageBytes::inline(&value)), 1024).unwrap()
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
        for cancel in [false, true] {
            let checks = AtomicUsize::new(0);
            let cancelled = || checks.fetch_add(1, Ordering::Relaxed) >= 256 && cancel;
            let query = crate::store::tests::budget();
            let admit = query.charge(0).unwrap();
            let mut cursor = LatestRows::new(
                Arc::clone(store.core()),
                &store.chain().genesis_hash(),
                entry.clone(),
                crate::store::Hold::Work(store.core().lease(1024)),
                key.clone(),
                point::Limit { rows: 128, bytes: 32 << 10 },
                admit,
                &cancelled,
                &[LatestSource {
                    kind: Storage::Changes(entry.clone()),
                    physical: 1..=1024,
                    window: 1..=1024,
                    absent: None,
                }],
                |_| None,
            )
            .unwrap();
            let mut winners = Vec::new();
            let mut payloads = 0;
            for (rows, reads) in &mut cursor {
                winners.extend(rows.unwrap());
                payloads += reads.iter().map(|read| read.payloads).sum::<u64>();
            }
            // The run's header page and its value pages: each version's value is its tag and
            // 200 bytes.
            let units = 1 + (1024 * 201_u64).div_ceil(file::raw::paged::PAGE as u64);
            if cancel {
                assert!(winners.is_empty(), "a partial key must not escape after cancellation");
                assert!(
                    payloads > 0 && payloads < units,
                    "cancelled continuation payloads: {payloads}"
                );
            } else {
                assert_eq!(winners.len(), 1);
                assert_eq!(winners[0].block, 1024);
                assert_eq!(
                    payloads, units,
                    "each of the key's pages is decoded once for the complete key"
                );
            }
            drop(cursor);

            assert_eq!(query.remaining_shared(), query.limit());
        }
        // A point read decodes only the key's latest version at or below the block, so no
        // continuation through earlier versions remains to cancel inside.
        for block in [1024, 1] {
            let active = || true;
            let query = crate::store::tests::budget();
            let mut admit = query.charge(0).unwrap();
            let (page, reads) = point::read(
                Arc::new(crate::state::kept::Publication::current(store.core())),
                &store.chain().genesis_hash(),
                &entry,
                crate::store::Hold::Work(store.core().lease(block)),
                &key,
                None,
                point::Limit { rows: 128, bytes: 32 << 10 },
                point::Absent::Captured(Some(0)),
                point::Provenance::Applied,
                &mut admit,
                &mut |_| Ok(()),
                Some(&active),
            );
            let payloads = reads.iter().map(|read| read.payloads).sum::<u64>();
            let page = page.unwrap().unwrap();
            assert_eq!(page, vec![rows[block as usize - 1].clone()]);
            let kept = reads.capacity() * size_of::<crate::import::cursor::FileReads>()
                + page.capacity() * size_of::<file::Row>()
                + page[0].capacity();
            assert_eq!(admit.bytes(), kept);
            assert_eq!(
                payloads, 2,
                "a point read at {block} decodes the run's header page and its value's page"
            );
            drop((page, reads, admit));
            assert_eq!(query.remaining_shared(), query.limit());
        }
        let refusal = Arc::new(shukuzo_core::memory::Budget::new(1).unwrap()).charge(0).unwrap();
        let cancelled = || false;
        let refused = LatestRows::new(
            Arc::clone(store.core()),
            &store.chain().genesis_hash(),
            entry.clone(),
            crate::store::Hold::Work(store.core().lease(1024)),
            key,
            point::Limit { rows: 128, bytes: 32 << 10 },
            refusal,
            &cancelled,
            &[LatestSource {
                kind: Storage::Changes(entry),
                physical: 1..=1024,
                window: 1..=1024,
                absent: None,
            }],
            |_| None,
        );
        let error = match refused {
            Err(error) => error,
            Ok(_) => panic!("selected source construction ignored admission"),
        };
        assert!(matches!(error, crate::StoreError::InsufficientMemory), "{error:?}");
    }
    #[test]
    fn selected_history_shares_direct_and_reconstructed_payloads_at_cache_zero() {
        let directory = shukuzo_test_utils::directory::scratch();
        let store = store(directory.path());
        let prefix = vec![7; 32];
        let entry = Entry::Main(Entry::of(&prefix).into_owned());
        let key = |suffix| [prefix.as_slice(), &[suffix]].concat();
        let row =
            |suffix, block, value| file::raw::storage(&key(suffix), block, value, 1024).unwrap();
        let mut published = store.core().facts();
        for (kind, range, bounds, rows) in [
            (
                Kind::Storage(Storage::Snapshot(entry.clone())),
                file::Range::Snapshot(1),
                (1, 1),
                vec![
                    row(1, 1, Some(StorageBytes::inline(b"a"))),
                    row(2, 1, Some(StorageBytes::inline(b"b"))),
                ],
            ),
            (
                Kind::Storage(Storage::Changes(entry.clone())),
                file::Range::Changes(2..=10),
                (2, 10),
                vec![
                    row(1, 5, Some(StorageBytes::inline(b"a"))),
                    row(1, 8, None),
                    row(2, 6, Some(StorageBytes::inline(b"b"))),
                    row(3, 9, Some(StorageBytes::inline(b"c"))),
                ],
            ),
        ] {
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
                    &(kind, bounds.0),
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
        for reconstructed in [false, true] {
            let mut sources = vec![
                LatestSource {
                    kind: Storage::Snapshot(entry.clone()),
                    physical: 1..=1,
                    window: 1..=5,
                    absent: None,
                },
                LatestSource {
                    kind: Storage::Changes(entry.clone()),
                    physical: 2..=5,
                    window: 1..=5,
                    absent: None,
                },
            ];
            if reconstructed {
                sources.push(LatestSource {
                    kind: Storage::Snapshot(entry.clone()),
                    physical: 8..=8,
                    window: 9..=10,
                    absent: Some(10),
                });
            }
            sources.push(LatestSource {
                kind: Storage::Changes(entry.clone()),
                physical: 9..=10,
                window: 9..=10,
                absent: Some(10),
            });
            let query = crate::store::tests::budget();
            let mut admit = query.charge(0).unwrap();
            let cancelled = || false;
            let mut cursor = LatestRows::new(
                Arc::clone(store.core()),
                &store.chain().genesis_hash(),
                entry.clone(),
                crate::store::Hold::Work(store.core().lease(10)),
                prefix.clone(),
                point::Limit { rows: 1, bytes: 32 << 10 },
                admit.split(0),
                &cancelled,
                &sources,
                |_| None,
            )
            .unwrap();
            let mut actual = Vec::new();
            let mut payloads = 0;
            for (rows, reads) in &mut cursor {
                actual.extend(rows.unwrap());
                payloads += reads.iter().map(|read| read.payloads).sum::<u64>();
            }
            assert_eq!(actual.len(), 3);
            assert_eq!(
                actual[0],
                row(1, 5, Some(StorageBytes::inline(b"a"))),
                "a reconstructed snapshot deletion is absence before global latest selection"
            );
            if reconstructed {
                assert_eq!(actual[1].block, 10);
                assert_eq!(file::storage(actual[1].payload()).unwrap(), None);
            } else {
                assert_eq!(actual[1], row(2, 1, Some(StorageBytes::inline(b"b"))));
            }
            assert_eq!(actual[2].block, 10);
            assert_eq!(file::storage(actual[2].payload()).unwrap(), None);
            assert_eq!(
                payloads, 2,
                "each of the two files decodes its one page once, a reconstructed snapshot \
                 reading the carried Changes page, and incompatible gap runs stay excluded"
            );
            drop(cursor);
            let mut versions = LatestRows::new(
                Arc::clone(store.core()),
                &store.chain().genesis_hash(),
                entry.clone(),
                crate::store::Hold::Work(store.core().lease(10)),
                prefix.clone(),
                point::Limit { rows: 1, bytes: 32 << 10 },
                admit,
                &cancelled,
                &sources,
                |_| None,
            )
            .unwrap()
            .versions([10].into_iter())
            .unwrap();
            let mut actual = Vec::new();
            let mut payloads = 0;
            for (rows, reads) in &mut versions {
                let rows = rows.unwrap();
                assert!(rows.len() <= 1);
                actual.extend(rows);
                payloads += reads.iter().map(|read| read.payloads).sum::<u64>();
            }
            assert_eq!(
                actual,
                vec![
                    row(1, 1, Some(StorageBytes::inline(b"a"))),
                    row(1, 5, Some(StorageBytes::inline(b"a"))),
                    row(1, 10, None),
                    row(2, 1, Some(StorageBytes::inline(b"b"))),
                    row(2, 10, None),
                    row(3, 9, Some(StorageBytes::inline(b"c"))),
                    row(3, 10, None),
                ]
            );
            assert_eq!(
                payloads, 2,
                "versions resume within a key on the carried pages, decoding each file's page \
                 once"
            );
            drop(versions);

            assert_eq!(query.remaining_shared(), query.limit());
        }
    }

    /// A selected snapshot at a block the flat rows hold hands out every key the flat rows hold,
    /// with the value a scan at that block reads.
    #[test]
    fn selected_snapshot_at_the_flat_state_hands_out_the_flat_rows() {
        use frame_decode::storage::encode_storage_key_prefix;
        let code = crate::import::tests::kept::runtime(false);
        let (_directory, store, _) =
            crate::import::tests::kept::history([code.clone(), code.clone(), code.clone(), code]);
        let prefix = encode_storage_key_prefix("Kept", "Second").to_vec();
        let entry = Entry::Main(Entry::of(&prefix).into_owned());
        let published = store.core().published.load_full();
        let point = published.published.finalized.unwrap().0;
        assert!(crate::state::kept::flat_available(&published.published, point));
        // reason: with no snapshot catalogued at the point, the selection reads it from the
        // flat rows.
        assert!(
            published
                .published
                .catalogue
                .get(&(Kind::Storage(Storage::Snapshot(entry.clone())), point))
                .is_none()
        );
        drop(published);
        let admit = shukuzo_core::memory::Charge::default();
        let mut seen = |_| Ok(());
        let (scanned, _) = point::read(
            Arc::new(crate::state::kept::Publication::current(store.core())),
            &store.chain().genesis_hash(),
            &entry,
            crate::store::Hold::Work(store.core().lease(point)),
            &prefix,
            None,
            point::Limit { rows: 1024, bytes: 1 << 20 },
            point::Absent::Captured(None),
            point::Provenance::Applied,
            &mut shukuzo_core::memory::Charge::default(),
            &mut seen,
            None,
        );
        let scanned: Vec<_> = scanned
            .unwrap()
            .unwrap()
            .iter()
            .map(|row| (row.key().to_vec(), row.payload().to_vec()))
            .collect();
        assert_ne!(scanned, []);
        let cancelled = || false;
        let cursor = LatestRows::new(
            Arc::clone(store.core()),
            &store.chain().genesis_hash(),
            entry.clone(),
            crate::store::Hold::Work(store.core().lease(point)),
            prefix.clone(),
            point::Limit { rows: 1024, bytes: 1 << 20 },
            admit,
            &cancelled,
            &[LatestSource {
                kind: Storage::Snapshot(entry.clone()),
                physical: point..=point,
                window: point..=point,
                absent: None,
            }],
            |_| None,
        )
        .unwrap();
        let selected: Vec<_> = cursor
            .flat_map(|(rows, _)| rows.unwrap())
            .map(|row| (row.key().to_vec(), row.payload().to_vec()))
            .collect();
        assert_eq!(selected, scanned);
    }

    /// A cursor binds the sources of its first page, while a fresh cursor checks the new bound.
    #[test]
    fn a_client_latest_read_keeps_its_sources_after_the_floor_advances() {
        let directory = shukuzo_test_utils::directory::scratch();
        let store = store(directory.path());
        let prefix = vec![7; 32];
        let entry = Entry::Main(Entry::of(&prefix).into_owned());
        let key = |suffix| [prefix.as_slice(), &[suffix]].concat();
        let row =
            |suffix, block, value| file::raw::storage(&key(suffix), block, value, 1024).unwrap();
        let mut published = store.core().facts();
        for (kind, range, from, rows) in [
            (
                Kind::Storage(Storage::Snapshot(entry.clone())),
                file::Range::Snapshot(1),
                1,
                vec![
                    row(1, 1, Some(StorageBytes::inline(b"a"))),
                    row(2, 1, Some(StorageBytes::inline(b"b"))),
                ],
            ),
            (
                Kind::Storage(Storage::Changes(entry.clone())),
                file::Range::Changes(2..=10),
                2,
                vec![row(3, 9, Some(StorageBytes::inline(b"c")))],
            ),
        ] {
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
                    &(kind, from),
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
        let sources = [
            LatestSource {
                kind: Storage::Snapshot(entry.clone()),
                physical: 1..=1,
                window: 1..=10,
                absent: None,
            },
            LatestSource {
                kind: Storage::Changes(entry.clone()),
                physical: 2..=10,
                window: 1..=10,
                absent: None,
            },
        ];
        let cancelled = || false;
        let new_read = || {
            LatestRows::new(
                Arc::clone(store.core()),
                &store.chain().genesis_hash(),
                entry.clone(),
                crate::store::Hold::Read(store.core().lease(10)),
                prefix.clone(),
                point::Limit { rows: 1, bytes: 32 << 10 },
                shukuzo_core::memory::Charge::default(),
                &cancelled,
                &sources,
                |_| None,
            )
            .unwrap()
        };
        let mut cursor = new_read();
        assert_eq!(store.core().leased(), Some(10));
        let first = cursor.next().unwrap().0.unwrap();
        assert_eq!(store.core().leased(), None);
        assert_eq!(first.len(), 1);
        assert_eq!(first.first().unwrap().key(), key(1));
        let write = store.core().db.begin_write().unwrap();
        let _ = write
            .open_table(crate::store::METADATA)
            .unwrap()
            .insert(crate::store::FIRST_KEPT, 11)
            .unwrap();
        write.commit().unwrap();
        let removed = store.core().facts();
        store.core().install(store.core().opened(removed).unwrap());
        let rows: Vec<_> = cursor.flat_map(|(rows, _)| rows.unwrap()).collect();
        let keys: Vec<_> = rows.iter().map(|row| row.key().to_vec()).collect();
        assert_eq!(keys, vec![key(2), key(3)]);
        let refused = new_read().next().unwrap().0.unwrap_err();
        assert!(matches!(refused, crate::StoreError::MissingHistory { block: 10 }));
    }

    /// A history read of held blocks that resumes after every row hands out each held write of a
    /// key once and oldest first, as one read in a single batch does.
    #[test]
    fn held_history_resumes_inside_a_key() {
        let directory = shukuzo_test_utils::directory::scratch();
        let store = store(directory.path());
        let prefix = vec![7; 32];
        let entry = Entry::Main(Entry::of(&prefix).into_owned());
        let key = |suffix: u8| [prefix.as_slice(), &[suffix]].concat();
        let writes = [
            (1, vec![(key(1), Some(vec![1]))]),
            (2, vec![(key(1), Some(vec![2])), (key(2), Some(vec![2]))]),
            (3, vec![(key(1), Some(vec![3]))]),
            (4, vec![(key(1), Some(vec![4])), (key(2), None)]),
        ];
        let changes: Vec<_> = writes
            .into_iter()
            .map(|(number, main)| {
                let version = sp_storage::StateVersion::V1;
                let made =
                    crate::changes::Changes::new(number, version, main, Vec::new(), Vec::new());
                Arc::new(made.unwrap())
            })
            .collect();
        let generation = crate::generation::Generation::new(Arc::new(event_listener::Event::new()));
        generation.append(&changes).unwrap();
        let mut published = store.core().facts();
        published.finalized = Some((4, sp_core::H256::zero()));
        published.held = crate::state::held::tests::undrained(
            published.drained(),
            published.finalized.as_ref(),
            &changes,
        );
        published.generations =
            Arc::new(vec![crate::store::LiveGeneration { ordinal: 1, blocks: 1..=4, generation }]);
        store.core().install(store.core().opened(published).unwrap());
        let cancelled = || false;
        let read = |rows: usize| -> Vec<(Vec<u8>, u32, Vec<u8>)> {
            let sources = [LatestSource {
                kind: Storage::Changes(entry.clone()),
                physical: 1..=4,
                window: 1..=4,
                absent: None,
            }];
            let cursor = LatestRows::new(
                Arc::clone(store.core()),
                &store.chain().genesis_hash(),
                entry.clone(),
                crate::store::Hold::Work(store.core().lease(4)),
                prefix.clone(),
                point::Limit { rows, bytes: 32 << 10 },
                shukuzo_core::memory::Charge::default(),
                &cancelled,
                &sources,
                |_| None,
            )
            .unwrap();
            let history = cursor.versions(core::iter::empty()).unwrap();
            let found = history.flat_map(|(batch, _)| batch.unwrap());
            found.map(|row| (Vec::from(row.key()), row.block, Vec::from(row.payload()))).collect()
        };
        let whole = read(1024);
        let written: Vec<_> = whole.iter().map(|(name, block, _)| (name.clone(), *block)).collect();
        assert_eq!(
            written,
            [(key(1), 1), (key(1), 2), (key(1), 3), (key(1), 4), (key(2), 2), (key(2), 4)]
        );
        assert_eq!(read(1), whole);
    }
}
