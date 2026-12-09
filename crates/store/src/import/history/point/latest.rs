use core::ops::{Bound, RangeInclusive};
use core::{fmt, mem};
use std::sync::Arc;

use shukuzo_core::merkle::Entry;
use sp_core::H256;

use crate::StoreError;
use crate::file::{self, Kind, Storage};
use crate::import::cursor;
use crate::import::history::merge::{self, Head, Heap};
use crate::import::history::point::{
    self, KeyAt, Limit, Scope, Source, files, flat_rows, require_boundary, source_boundary, storage,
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
}

/// Streams the latest rows of one prefix, reading the recipes' physical versions in order.
/// Streams the latest rows of one prefix, reading the recipes' physical versions in order.
pub struct LatestRows<C> {
    core: Arc<Core>,
    chain: H256,
    entry: Entry,
    prefix: Vec<u8>,
    limit: Limit,
    admit: shukuzo_core::memory::Charge,
    cancelled: C,
    recipes: Vec<Recipe>,
    domains: Vec<Domain>,
    sources: Sources,
    recipe_bytes: usize,
    /// The bytes the open sources, the seeds and the merged key hold between batches.
    carried: usize,
    output: Versions,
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

/// A reader's sources: resolved from its recipes when it binds them, opened by its first read and
/// kept open to its end.
enum Sources {
    Unbound,
    Captured { resolved: Vec<Resolved>, flat: Option<Arc<View>> },
    Open(Box<Merge>),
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

const _: () = assert!(size_of::<Input>() == 888);

/// The merge of a reader's open sources, kept between batches: the heap of the sources whose head
/// is past the merged key, the sources holding that key and the key.
struct Merge {
    inputs: Vec<Input>,
    heap: Heap,
    at: Vec<usize>,
    key: Vec<u8>,
    key_capacity: usize,
}

/// A source of the merge: point's walk of it in key order, the windows it serves and how far the
/// selection has taken its head key.
struct Input {
    source: point::Input<'static>,
    descriptors: Vec<Descriptor>,
    /// A Keys head's versions still to consider.
    versions: core::ops::Range<usize>,
    /// A held head key's writes the windows select, newest first.
    places: Vec<Place>,
}

/// One batch's rows, their bytes, the row that opens the next batch and the bytes it hands out.
struct Batch<'reader> {
    rows: Vec<file::Row>,
    bytes: usize,
    limit: Limit,
    pending: &'reader mut Option<file::Row>,
    handed: usize,
}

#[derive(Default)]
struct Slot {
    /// A snapshot window's seed: the newest version at or before its point.
    candidate: Option<Arc<file::Row>>,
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
    size_of::<Domain>() == 5 * size_of::<u32>(),
    "a domain is a range and an optional block, with no padding",
);
const _: () = assert!(
    size_of::<Descriptor>() == 3 * size_of::<usize>(),
    "a descriptor is a domain index and a range, padded to three words",
);
const _: () = assert!(
    size_of::<Slot>() == 2 * size_of::<usize>(),
    "a slot is a candidate that uses the row pointer as its niche, and a capacity",
);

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
        points: impl Iterator<Item = u32>,
    ) -> Result<Self, StoreError> {
        let entry_bytes = crate::availability::entry_bytes(&entry)?;
        let bytes = sources
            .len()
            .checked_mul(size_of::<Recipe>() + size_of::<Domain>() + entry_bytes)
            .ok_or(StoreError::SizeOverflow)?;
        crate::finality::admission(&mut admit, bytes)?;
        let mut recipes = Vec::with_capacity(sources.len());
        let mut domains = Vec::with_capacity(sources.len());
        for LatestSource { kind, physical, window } in sources {
            let point =
                if matches!(kind, Storage::Snapshot(_)) { Some(*physical.start()) } else { None };
            let domain = match domains
                .iter()
                .position(|domain: &Domain| domain.point == point && domain.window == *window)
            {
                Some(index) => index,
                None => {
                    domains.push(Domain { point, window: window.clone() });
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
        let (versions, versions_bytes) = Versions::new(&mut admit, domains.len(), points)?;
        let bytes = bytes.checked_add(versions_bytes).ok_or(StoreError::SizeOverflow)?;
        Ok(Self {
            core,
            chain: *chain,
            entry,
            prefix,
            limit,
            admit,
            cancelled,
            recipes,
            domains,
            sources: Sources::Unbound,
            recipe_bytes: bytes,
            carried: 0,
            output: versions,
            reserved: bytes,
            ended: false,
            pending: None,
            reads: Vec::new(),
            hold: Some(hold),
        })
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
        self.sources = Sources::Captured { resolved, flat };
        self.recipes = Vec::new();
        self.recipe_bytes = used;
        if matches!(hold, crate::store::Hold::Read(_)) {
            self.hold = None;
        }
        Ok(())
    }

    fn read(&mut self) -> Result<Option<Vec<file::Row>>, StoreError> {
        match self.batch() {
            // reason: a source refuses a walk once the read is cancelled, which ends it quietly.
            Err(StoreError::QueryClosed) if (self.cancelled)() => Ok(None),
            result => result,
        }
    }

    fn batch(&mut self) -> Result<Option<Vec<file::Row>>, StoreError> {
        self.reads.clear();
        if (self.cancelled)() {
            return Ok(None);
        }
        if matches!(self.sources, Sources::Unbound) {
            self.capture()?;
        }
        if let Some(row) = self.pending.take() {
            self.carried = self.carried.saturating_sub(row_bytes(&row));
            return Ok(Some(vec![row]));
        }
        let counters = self.reads.capacity() * point::READ_ROW_BYTES;
        let mut used = self.recipe_bytes;
        let carried = counters.checked_add(self.carried).ok_or(StoreError::SizeOverflow)?;
        point::batch_reserve(carried, &mut used, &mut self.reserved, &mut self.admit)?;
        let cancelled = &self.cancelled;
        let scope = Scope {
            entry: &self.entry,
            prefix: &self.prefix,
            to: Bound::Unbounded,
            active: Some(&|| !cancelled()),
        };
        if let Sources::Captured { resolved, flat } = &mut self.sources {
            let (resolved, flat) = (mem::take(resolved), flat.take());
            self.sources = Sources::Open(open(resolved, flat.as_ref(), &scope, &mut |bytes| {
                point::batch_reserve(bytes, &mut used, &mut self.reserved, &mut self.admit)
            })?);
        }
        let Sources::Open(merge) = &mut self.sources else {
            unreachable!("the first read opened the captured sources");
        };
        let limit = self.limit;
        let mut batch =
            Batch { rows: Vec::new(), bytes: 0, limit, pending: &mut self.pending, handed: 0 };
        let result = merge.keys(
            &scope,
            &self.domains,
            &mut self.output,
            &mut batch,
            &mut |bytes| {
                point::batch_reserve(bytes, &mut used, &mut self.reserved, &mut self.admit)
            },
            cancelled,
        );
        point::measured(merge.inputs.iter_mut().map(|input| &mut input.source), &mut self.reads);
        let Batch { rows, handed, bytes: _, limit: _, pending: _ } = batch;
        self.carried = used - self.recipe_bytes - counters - handed;
        result.map(|done| if done && !rows.is_empty() { Some(rows) } else { None })
    }
}

/// Opens the resolved sources from the entry's first key and pushes those holding a key.
fn open(
    resolved: Vec<Resolved>,
    flat: Option<&Arc<View>>,
    scope: &Scope<'_>,
    reserve: &mut impl FnMut(usize) -> Result<(), StoreError>,
) -> Result<Box<Merge>, StoreError> {
    let (entry, prefix) = (scope.entry, scope.prefix);
    let sources = resolved.len();
    let slots = size_of::<Input>() + 2 * size_of::<usize>();
    let bytes = sources.checked_mul(slots).and_then(|bytes| bytes.checked_add(size_of::<Merge>()));
    reserve(bytes.ok_or(StoreError::SizeOverflow)?)?;
    let (mut inputs, mut at) = (Vec::new(), Vec::new());
    let (Ok(()), Ok(())) = (inputs.try_reserve_exact(sources), at.try_reserve_exact(sources))
    else {
        return Err(StoreError::OutOfMemory);
    };
    let mut heap = Heap::with_capacity(sources)?;
    for Resolved { source, descriptors } in resolved {
        let source = match source {
            either::Either::Right(StateSource::Flat) => {
                let view = flat.expect("a flat source has a captured view");
                let (from, to) = (Bound::Unbounded, Bound::Unbounded);
                Source::Flat(flat_rows(view, entry, prefix, &from, &to, reserve)?)
            }
            either::Either::Right(StateSource::Held(branch)) => {
                reserve(Cursor::BYTES)?;
                let (child, _) = storage(entry, &[]);
                let cursor = branch.cursor(Trie::of(child), &Bound::Included(prefix));
                Source::Held(point::Held { branch, cursor, stands: false, capacity: 0 })
            }
            either::Either::Left(pin) => {
                let blocks = descriptors.iter().map(|descriptor| &descriptor.blocks);
                let lower = blocks.clone().map(|blocks| *blocks.start()).min();
                let upper = blocks.map(|blocks| *blocks.end()).max();
                let (Some(lower), Some(block)) = (lower, upper) else {
                    unreachable!("a resolved source has a descriptor")
                };
                let (region, opening) = pin.region()?;
                let window = file::raw::paged::Window { lower, block };
                let from = Bound::Unbounded;
                let opened = (pin, region, opening);
                let Some(file) = point::file_source(opened, &from, scope, window, 0, reserve)?
                else {
                    continue;
                };
                file
            }
        };
        let source = point::Input { source, ended: false };
        let mut input = Input { source, descriptors, versions: 0..0, places: Vec::new() };
        input.advance(scope, reserve)?;
        let holds = input.head().is_some();
        inputs.push(input);
        if holds {
            heap.push(&inputs, inputs.len() - 1);
        }
    }
    Ok(Box::new(Merge { inputs, heap, at, key: Vec::new(), key_capacity: 0 }))
}

impl Merge {
    /// Hands the versions of the merged keys into `batch` until it fills or the sources end:
    /// `false` once the read is cancelled.
    fn keys(
        &mut self,
        scope: &Scope<'_>,
        domains: &[Domain],
        versions: &mut Versions,
        batch: &mut Batch<'_>,
        reserve: &mut impl FnMut(usize) -> Result<(), StoreError>,
        cancelled: &dyn Fn() -> bool,
    ) -> Result<bool, StoreError> {
        loop {
            if self.at.is_empty() && !self.gather(scope, reserve)? {
                return Ok(true);
            }
            while let Some(row) =
                versions.next(self, domains, reserve, &mut batch.handed, cancelled)?
            {
                if !batch.append(row, reserve)? {
                    return Ok(true);
                }
            }
            // reason: a cancelled walk stops inside its key, which it has not finished.
            if cancelled() {
                return Ok(false);
            }
            versions.position = Position::Before;
            forget(&mut versions.slots);
            while let Some(index) = self.at.pop() {
                let input = self.inputs.get_mut(index).expect("a merged source is an input");
                input.advance(scope, reserve)?;
                if input.head().is_some() {
                    self.heap.push(&self.inputs, index);
                }
            }
        }
    }

    /// Takes the sources holding the least key off the heap, opening a fenced source that comes
    /// first; `false` once no source holds a key.
    fn gather(
        &mut self,
        scope: &Scope<'_>,
        reserve: &mut impl FnMut(usize) -> Result<(), StoreError>,
    ) -> Result<bool, StoreError> {
        while let Some(first) = self.heap.first() {
            let input = self.inputs.get_mut(first).expect("a heap entry indexes an input");
            if input.fenced() {
                input.advance(scope, reserve)?;
                self.heap.replace(&self.inputs);
                continue;
            }
            let (key, _) = merge::head(&self.inputs, first);
            if self.at.is_empty() {
                point::grow(&mut self.key_capacity, key.len(), reserve)?;
                self.key.clear();
                let Ok(()) = self.key.try_reserve_exact(key.len()) else {
                    return Err(StoreError::OutOfMemory);
                };
                self.key.extend_from_slice(key);
            } else if key != self.key.as_slice() {
                break;
            }
            self.at.push(first);
            self.heap.pop(&self.inputs);
        }
        // reason: at one key and block the source resolved first wins.
        self.at.sort_unstable();
        for &index in &self.at {
            self.inputs.get_mut(index).expect("a merged source is an input").arrive()?;
        }
        Ok(!self.at.is_empty())
    }
}

/// The bytes a row holds while a batch or the reader keeps it.
fn row_bytes(row: &file::Row) -> usize {
    3 * size_of::<file::Row>() + row.capacity()
}

fn serves(descriptors: &[Descriptor], block: u32) -> bool {
    descriptors.iter().any(|descriptor| descriptor.blocks.contains(&block))
}

impl Batch<'_> {
    /// Adds `row`, or keeps it to open the next batch when it would pass the byte limit; `false`
    /// once the batch is full.
    fn append(
        &mut self,
        row: file::Row,
        reserve: &mut impl FnMut(usize) -> Result<(), StoreError>,
    ) -> Result<bool, StoreError> {
        let bytes = row_bytes(&row);
        reserve(bytes)?;
        let length = row.bytes();
        if !self.rows.is_empty() && self.bytes.saturating_add(length) > self.limit.bytes {
            *self.pending = Some(row);
            return Ok(false);
        }
        self.handed += bytes;
        self.bytes = self.bytes.checked_add(length).ok_or(StoreError::SizeOverflow)?;
        self.rows.push(row);
        Ok(self.rows.len() < self.limit.rows && self.bytes < self.limit.bytes)
    }
}

fn forget(slots: &mut [Slot]) {
    for slot in slots {
        slot.candidate = None;
    }
}

fn reads_directly(descriptor: &Descriptor, domains: &[Domain], block: u32) -> bool {
    let domain = domains.get(descriptor.domain).expect("a descriptor names a domain");
    domain.point.is_none() && descriptor.blocks.contains(&block) && domain.window.contains(&block)
}

impl Versions {
    /// The history output over `domains` logical windows, with the absent points it lists, and the
    /// bytes it admitted.
    fn new(
        admit: &mut shukuzo_core::memory::Charge,
        domains: usize,
        points: impl Iterator<Item = u32>,
    ) -> Result<(Self, usize), StoreError> {
        let mut bytes = domains.checked_mul(size_of::<Slot>()).ok_or(StoreError::SizeOverflow)?;
        crate::finality::admission(admit, bytes)?;
        let mut slots = Vec::with_capacity(domains);
        slots.resize_with(domains, Slot::default);
        let mut absent = Vec::new();
        for point in points {
            file::raw::room(&mut absent, |growth| {
                let wanted = bytes.checked_add(growth).ok_or(StoreError::SizeOverflow)?;
                crate::finality::admission(admit, growth)?;
                bytes = wanted;
                Ok(())
            })?;
            absent.push(point);
        }
        Ok((Self { absent, slots, position: Position::Before }, bytes))
    }

    /// The next version of the merged key the selection hands, none once the key ends or the read
    /// is cancelled.
    fn next(
        &mut self,
        merge: &mut Merge,
        domains: &[Domain],
        reserve: &mut impl FnMut(usize) -> Result<(), StoreError>,
        handed: &mut usize,
        cancelled: &dyn Fn() -> bool,
    ) -> Result<Option<file::Row>, StoreError> {
        loop {
            if cancelled() {
                return Ok(None);
            }
            let inputs = &mut merge.inputs;
            let physical = merge
                .at
                .iter()
                .filter_map(|&index| inputs.get_mut(index).and_then(Input::version))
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
            let output = self.take_block(merge, block, domains, reserve, handed)?;
            if !self.position.before(block) {
                continue;
            }
            let at = KeyAt { key: &merge.key, block };
            let output = self.present(&at, domains, absent, output, reserve, handed)?;
            if output.is_some() {
                return Ok(output);
            }
        }
    }

    /// Takes each merged source's version at `block`, in source order: the first a window reads
    /// directly is the output, and every version a snapshot window holds is its seed candidate.
    fn take_block(
        &mut self,
        merge: &mut Merge,
        block: u32,
        domains: &[Domain],
        reserve: &mut impl FnMut(usize) -> Result<(), StoreError>,
        handed: &mut usize,
    ) -> Result<Option<file::Row>, StoreError> {
        let mut output = None;
        for &index in &merge.at {
            let input = merge.inputs.get_mut(index).expect("a merged source is an input");
            if input.version() != Some(block) {
                continue;
            }
            let row = input.take(reserve)?;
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
                let bytes = size_of::<file::Row>() + row.key().len() + row.payload().len();
                reserve(bytes)?;
                *handed += bytes;
                output = Some(row.clone());
            }
            if has_snapshots {
                consider(row, snapshots, &mut self.slots, reserve)?;
            } else if direct {
                output = Some(row);
            }
        }
        Ok(output)
    }

    fn present(
        &mut self,
        at: &KeyAt<'_>,
        domains: &[Domain],
        absent: Option<u32>,
        mut output: Option<file::Row>,
        reserve: &mut impl FnMut(usize) -> Result<(), StoreError>,
        handed: &mut usize,
    ) -> Result<Option<file::Row>, StoreError> {
        let KeyAt { key, block } = *at;
        // reason: `slots` holds one slot for each of `domains`.
        for (slot, domain) in
            self.slots.iter_mut().zip(domains).filter(|(_, domain)| domain.point == Some(block))
        {
            if let Some(candidate) = slot.candidate.take()
                && domain.window.contains(&block)
                && file::storage(candidate.payload())?.is_some()
                && output.is_none()
            {
                let bytes =
                    size_of::<file::Row>() + candidate.key().len() + candidate.payload().len();
                reserve(bytes)?;
                *handed += bytes;
                let mut row = (*candidate).clone();
                row.block = block;
                output = Some(row);
            }
        }
        if output.is_none()
            && absent == Some(block)
            && matches!(self.position, Position::Present(_))
        {
            reserve(size_of::<file::Row>() + key.len() + 1)?;
            *handed += size_of::<file::Row>() + key.len() + 1;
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

fn consider<'descriptors>(
    row: file::Row,
    descriptors: impl Iterator<Item = &'descriptors Descriptor>,
    slots: &mut [Slot],
    reserve: &mut impl FnMut(usize) -> Result<(), StoreError>,
) -> Result<(), StoreError> {
    let block = row.block;
    let capacity = row
        .capacity()
        .checked_add(size_of::<file::Row>() + 4 * size_of::<usize>())
        .ok_or(StoreError::SizeOverflow)?;
    let (mut row, mut shared) = (Some(row), None);
    for descriptor in descriptors.filter(|descriptor| descriptor.blocks.contains(&block)) {
        let slot = slots.get_mut(descriptor.domain).expect("a descriptor names a slot");
        if slot.candidate.as_ref().is_some_and(|seed| seed.block > block) {
            continue;
        }
        // reason: each slot a row replaces admits its capacity before the row is shared; no page
        // or key map is kept.
        if capacity > slot.capacity {
            reserve(capacity - slot.capacity)?;
            slot.capacity = capacity;
        }
        let shared =
            shared.get_or_insert_with(|| Arc::new(row.take().expect("the row is shared once")));
        slot.candidate = Some(Arc::clone(shared));
    }
    Ok(())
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

impl Head for Input {
    fn head(&self) -> Option<(&[u8], u32)> {
        self.source.head()
    }

    fn fenced(&self) -> bool {
        self.source.fenced()
    }
}

impl Input {
    /// Walks this source past its head key to the next key with a version its windows hold.
    fn advance(
        &mut self,
        scope: &Scope<'_>,
        reserve: &mut impl FnMut(usize) -> Result<(), StoreError>,
    ) -> Result<(), StoreError> {
        self.source.release();
        self.places.clear();
        match &mut self.source.source {
            Source::Flat(flat) => {
                flat.advance::<file::Row>(
                    scope.entry,
                    scope.prefix,
                    point::Provenance::Reported,
                    0,
                )?;
            }
            Source::Held(held) => {
                let (descriptors, places) = (&self.descriptors, &mut self.places);
                let first = descriptors.iter().map(|descriptor| *descriptor.blocks.start()).min();
                let first = first.expect("a resolved source has a descriptor");
                held.advance(scope, |branch, newest| {
                    let served = branch.history(newest, first);
                    for place in served.filter(|place| serves(descriptors, place.number())) {
                        file::raw::room(places, &mut *reserve)?;
                        places.push(place);
                    }
                    Ok(!places.is_empty())
                })?;
            }
            Source::Keys(keys) => keys.advance(scope)?,
            Source::Fenced(fenced) => {
                let mut keys = fenced.open(reserve)?;
                keys.advance(scope)?;
                self.source.source = Source::Keys(keys);
            }
            // reason: history reads an unapplied range's segments as files.
            Source::Indexed(_) => unreachable!("a history source is flat, held or a file"),
        }
        Ok(())
    }

    /// Readies the head key's versions: a Keys run's arrays are resolved and its versions start
    /// at the first its windows can hold.
    fn arrive(&mut self) -> Result<(), StoreError> {
        let Source::Keys(keys) = &mut self.source.source else { return Ok(()) };
        let Some(walked) = keys.head.as_mut() else { return Ok(()) };
        let count = keys.pages.walked_versions(walked)?;
        self.versions = keys.pages.walked_from(walked, keys.window.lower)..count;
        Ok(())
    }

    /// The block of the head key's next version this source hands that its windows hold.
    fn version(&mut self) -> Option<u32> {
        match &self.source.source {
            Source::Flat(flat) => flat
                .head()
                .map(|(_, block)| block)
                .filter(|&block| serves(&self.descriptors, block)),
            Source::Held(_) => self.places.last().map(|place| place.number()),
            Source::Keys(keys) => {
                let walked = keys.head.as_ref()?;
                while self.versions.start < self.versions.end {
                    let block = keys.pages.walked_block(walked, self.versions.start);
                    if block > keys.window.block {
                        self.versions.start = self.versions.end;
                    } else if serves(&self.descriptors, block) {
                        return Some(block);
                    } else {
                        self.versions.start += 1;
                    }
                }
                None
            }
            Source::Fenced(_) | Source::Indexed(_) => None,
        }
    }

    /// The row of the version [`Input::version`] found, its value read now.
    fn take(
        &mut self,
        reserve: &mut impl FnMut(usize) -> Result<(), StoreError>,
    ) -> Result<file::Row, StoreError> {
        match &mut self.source.source {
            Source::Flat(flat) => flat.take::<file::Row>(reserve),
            Source::Held(held) => {
                let place = self.places.pop().expect("a held version is a selected write");
                let (key, _) = held.cursor.write().expect("a standing held source is at a write");
                point::held_row(&held.branch, key, place, &mut held.capacity, reserve)
            }
            Source::Keys(keys) => {
                let walked = keys.head.as_ref().expect("a Keys version is its head's");
                let version = self.versions.start;
                self.versions.start += 1;
                let payload = keys.pages.walked_payload(walked, version)?;
                let required = walked
                    .key()
                    .len()
                    .checked_mul(3)
                    .and_then(|bytes| bytes.checked_add(payload))
                    .ok_or(StoreError::SizeOverflow)?;
                point::grow(&mut keys.capacity, required, reserve)?;
                keys.pages.walked_version(walked, version, required)
            }
            Source::Fenced(_) | Source::Indexed(_) => {
                unreachable!("a source hands a version only once open")
            }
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
                budgets: crate::Budgets { cache_bytes: 0 },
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
                &[LatestSource { kind: Storage::Snapshot(entry), physical: 1..=1, window: 1..=1 }],
                |_| None,
                core::iter::empty(),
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
                    },
                    LatestSource {
                        kind: Storage::Changes(entry.clone()),
                        physical: 2..=5,
                        window: 1..=5,
                    },
                    LatestSource {
                        kind: Storage::Snapshot(entry.clone()),
                        physical: seed..=seed,
                        window: 9..=10,
                    },
                    LatestSource {
                        kind: Storage::Changes(entry.clone()),
                        physical: 9..=10,
                        window: 9..=10,
                    },
                ],
                |_| None,
                absent.into_iter(),
            )
            .unwrap();
            let mut actual = Vec::new();
            let mut payloads = 0;
            for (rows, reads) in &mut cursor {
                actual.extend(rows.unwrap());
                payloads += reads.iter().map(|read| read.payloads).sum::<u64>();
            }
            let deleted =
                |suffix, block| file::raw::storage(&key(suffix), block, None, 1024).unwrap();
            // reason: the history hands every version inside the windows, each key's oldest
            // first. A snapshot seed outside its window adds none, and a listed absence deletes
            // each key present before it.
            let expected = match absent {
                None => vec![row(1, 1), row(1, 5), row(2, 1), row(3, 9)],
                Some(8) => {
                    vec![row(1, 1), row(1, 5), deleted(1, 8), row(2, 1), deleted(2, 8), row(3, 9)]
                }
                Some(_) => vec![
                    row(1, 1),
                    row(1, 5),
                    deleted(1, 10),
                    row(2, 1),
                    deleted(2, 10),
                    row(3, 9),
                    deleted(3, 10),
                ],
            };
            assert_eq!(actual, expected, "absent {absent:?}");
            assert_eq!(
                payloads,
                if seed == 1 { 3 } else { 4 },
                "each selected source decodes its one page once: later batches resume on the \
                 carried page"
            );
            drop(cursor);

            assert_eq!(query.remaining(), query.limit());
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
                budgets: crate::Budgets { cache_bytes: 0 },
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
        let mut complete = Vec::new();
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
                }],
                |_| None,
                core::iter::empty(),
            )
            .unwrap();
            let mut versions = Vec::new();
            let mut batches = Vec::new();
            let mut payloads = 0;
            for (rows, reads) in &mut cursor {
                let rows = rows.unwrap();
                if !rows.is_empty() {
                    batches.push(rows.len());
                }
                versions.extend(rows);
                payloads += reads.iter().map(|read| read.payloads).sum::<u64>();
            }
            // The run's header page and its value pages: each version's value is its tag and
            // 200 bytes.
            let units = 1 + (1024 * 201_u64).div_ceil(file::raw::paged::PAGE as u64);
            assert_eq!(versions, rows[..versions.len()], "the key's versions, oldest first");
            if cancel {
                assert!(
                    versions.len() < rows.len() && complete.starts_with(&batches),
                    "only the batches completed before cancellation escape: {batches:?} of {complete:?}"
                );
                assert!(
                    payloads > 0 && payloads < units,
                    "cancelled continuation payloads: {payloads}"
                );
            } else {
                assert_eq!(versions.len(), rows.len());
                assert_eq!(
                    payloads, units,
                    "each of the key's pages is decoded once for the complete key"
                );
                complete = batches;
            }
            drop(cursor);

            assert_eq!(query.remaining(), query.limit());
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
            assert_eq!(query.remaining(), query.limit());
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
            &[LatestSource { kind: Storage::Changes(entry), physical: 1..=1024, window: 1..=1024 }],
            |_| None,
            core::iter::empty(),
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
                },
                LatestSource {
                    kind: Storage::Changes(entry.clone()),
                    physical: 2..=5,
                    window: 1..=5,
                },
            ];
            if reconstructed {
                sources.push(LatestSource {
                    kind: Storage::Snapshot(entry.clone()),
                    physical: 8..=8,
                    window: 9..=10,
                });
            }
            sources.push(LatestSource {
                kind: Storage::Changes(entry.clone()),
                physical: 9..=10,
                window: 9..=10,
            });
            let query = crate::store::tests::budget();
            let admit = query.charge(0).unwrap();
            let cancelled = || false;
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
                [10].into_iter(),
            )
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

            assert_eq!(query.remaining(), query.limit());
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
        let point = published.published.committed.unwrap().number();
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
            }],
            |_| None,
            core::iter::empty(),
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
            },
            LatestSource {
                kind: Storage::Changes(entry.clone()),
                physical: 2..=10,
                window: 1..=10,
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
                core::iter::empty(),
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
        published.committed = Some(crate::store::CommittedHead::new(4, &sp_core::H256::zero()));
        published.held = crate::state::held::tests::undrained(
            published.drained(),
            published.committed.as_ref(),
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
                core::iter::empty(),
            )
            .unwrap();
            let found = cursor.flat_map(|(batch, _)| batch.unwrap());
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
