use crate::StoreError;
use crate::file::raw::{KeyRow, PayloadKind, key_order};
use crate::file::{self, Kind, Range, raw};
use crate::generation::{KeyRef, Lookup, Start};
use crate::pin::Pin;
use crate::state::kept;
use crate::store::Core;
use core::cmp::{Ordering, Reverse};
use core::ops::{Bound, RangeInclusive};
use shukuzo_core::memory::Budget;
use shukuzo_core::merkle::{Entry, StorageBytes};
use sp_core::H256;
use std::collections::{BTreeMap, BinaryHeap};
use std::sync::{Arc, Weak};

/// Whether an input holds a derivation's parent state or its changes. A base row orders before a
/// change row of the same key and block.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum Role {
    Base,
    Change,
}

struct Head {
    row: file::Row,
    role: Role,
    input: usize,
}

impl PartialEq for Head {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other).is_eq()
    }
}
impl Eq for Head {}
impl PartialOrd for Head {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}
impl Ord for Head {
    fn cmp(&self, other: &Self) -> Ordering {
        // reason: push validated every key under its input's kind, which all inputs share, and
        // validated keys order by their bytes.
        self.row
            .key()
            .cmp(other.row.key())
            .then(self.row.block.cmp(&other.row.block))
            .then(self.role.cmp(&other.role))
            .then(self.input.cmp(&other.input))
    }
}

#[expect(
    clippy::large_enum_variant,
    reason = "a file's rows are the common source; boxing them allocates once per merge input"
)]
enum Rows<'pin> {
    /// A file's rows in its own key order, read a page within the input's own allowance at a
    /// time.
    File { rows: raw::paged::rows::KeyRows<'pin>, allowance: usize },
    /// The keys a reconstructed state holds at one block, with the charge of the last row built,
    /// held until the merge's consumer has taken it.
    Keys { rows: Box<kept::HistoryRows<KeyRow>>, block: u32, row: shukuzo_core::memory::Charge },
    /// One storage entry's rows of a generation within a window.
    Generation(Box<Generation>),
    /// An unapplied file range's kept segments as one input, through their key index.
    Indexed(Box<Indexed<'pin>>),
    /// A drained generation's rows from the files that replaced it, after its last row, with the
    /// charge of those files' inputs.
    Replaced {
        merge: Box<Merge<'static>>,
        after: Option<Position>,
        _charge: shukuzo_core::memory::Charge,
    },
}

/// One entry's rows within a window from a file range's kept segments, key by key through their
/// key index: each read opens the one segment holding a key's next versions and returns them
/// within the input's allowance.
struct Indexed<'pin> {
    segments: Segments<'pin>,
    entry: Entry,
    window: RangeInclusive<u32>,
    allowance: usize,
    /// The key being read, its place and its next version there; `None` before the first key.
    at: Option<(Box<[u8]>, usize, usize)>,
}

impl Indexed<'_> {
    /// The next rows, in key and block order; `None` past the last key.
    fn read(&mut self) -> Result<Option<Vec<file::Row>>, StoreError> {
        let Some(keys) = self.segments.kept_keys(&self.entry) else { return Ok(None) };
        loop {
            let Some((key, place, version)) = self.at.take() else { return Ok(None) };
            // reason: positions are taken only from the index's own keys.
            let places = keys.get(&key).expect("positions come from index keys");
            let Some(held) = places.get(place) else {
                self.at = keys
                    .range::<[u8], _>((Bound::Excluded(&*key), Bound::Unbounded))
                    .next()
                    .map(|(key, _)| (key.clone(), 0, 0));
                continue;
            };
            if held.last < *self.window.start() || held.first > *self.window.end() {
                self.at = Some((key, place + 1, 0));
                continue;
            }
            let Some(pin) = self.segments.pins.get(&held.segment) else {
                return Err(StoreError::MissingSegment { block: held.segment });
            };
            let mut pages = pin.raw(self.allowance)?;
            // The allowance holds the segment's reader, which stays open while the rows are
            // built; the rows, each with its key and its place in their vector, take the rest.
            let output = self.allowance.saturating_sub(pages.row_required()?);
            let mut run = pages.run_at(held.at)?;
            let versions = run.versions()?;
            let (mut taken, mut bytes) = (0, 0_usize);
            let mut next = versions;
            for at in version..versions {
                let block = run.block(at).0;
                if block > *self.window.end() {
                    break;
                }
                if block < *self.window.start() {
                    continue;
                }
                let length =
                    key.len().checked_add(run.payload(at)?).ok_or(StoreError::SizeOverflow)?;
                let charged = bytes
                    .checked_add(length)
                    .and_then(|bytes| bytes.checked_add(size_of::<file::Row>()))
                    .ok_or(StoreError::SizeOverflow)?;
                if charged > output {
                    next = at;
                    break;
                }
                bytes = charged;
                taken += 1;
            }
            if next < versions && taken == 0 {
                return Err(StoreError::InsufficientMemory);
            }
            let mut rows = Vec::new();
            let Ok(()) = rows.try_reserve_exact(taken) else { return Err(StoreError::OutOfMemory) };
            for at in version..next {
                if rows.len() == taken {
                    break;
                }
                if !self.window.contains(&run.block(at).0) {
                    continue;
                }
                let length =
                    key.len().checked_add(run.payload(at)?).ok_or(StoreError::SizeOverflow)?;
                rows.push(run.row::<file::Row>(at, length)?);
            }
            self.at = Some(if next < versions { (key, place, next) } else { (key, place + 1, 0) });
            if !rows.is_empty() {
                return Ok(Some(rows));
            }
        }
    }
}

/// A merged generation's last main-storage key and block, with the charge of its copied key.
struct Position {
    key: Vec<u8>,
    block: u32,
    _charge: shukuzo_core::memory::Charge,
}

/// What a generation's next step selected.
enum Selected {
    /// A row within the entry and window.
    Row(file::Row),
    /// The generation moved past the entry.
    Past,
    /// The generation drained.
    Drained,
}

/// One storage entry's generation rows by key, resolved again through the current catalogue
/// once the closing owner drains the generation.
struct Generation {
    core: Arc<Core>,
    chain: H256,
    #[expect(
        clippy::disallowed_types,
        reason = "the closing owner drops the generation while this reader lives, so the reader must not keep it alive"
    )]
    generation: Weak<crate::generation::Generation>,
    lineage: Option<Arc<crate::state::Lineage>>,
    entry: Entry,
    window: RangeInclusive<u32>,
    /// The main-storage key and block of the last generation row read.
    after: Option<Position>,
    /// The charge of the last row built, held until the merge's consumer has taken it.
    row: shukuzo_core::memory::Charge,
    budget: Option<Arc<Budget>>,
}

/// The parent state of a merged entry, at one block.
pub(crate) enum Parent<'pin> {
    /// The entry's snapshot file of that block.
    Snapshot { pin: Box<Pin<'pin>>, point: u32 },
    /// The entry's keys, reconstructed through kept history.
    Keys { rows: Box<kept::HistoryRows<KeyRow>>, point: u32 },
}

/// The published state a merge reads, and how a pin of it is held for the merge's own lifetime.
#[derive(Clone, Copy)]
pub(crate) struct Selection<'published, 'pin> {
    published: &'published crate::store::Published,
    hold: fn(Pin<'published>) -> Pin<'pin>,
    lineages: Option<&'published crate::store::IndexedRanges>,
}

impl<'published, 'pin> Selection<'published, 'pin> {
    /// The selection of `published`, each pin of it held through `hold`.
    pub(crate) const fn new(
        published: &'published crate::store::Published,
        hold: fn(Pin<'published>) -> Pin<'pin>,
    ) -> Self {
        Self { published, hold, lineages: None }
    }

    /// The publication's immutable generation lineages are part of the source.
    pub(crate) const fn captured(
        published: &'published crate::store::Committed,
        hold: fn(Pin<'published>) -> Pin<'pin>,
    ) -> Self {
        Self { published: &published.published, hold, lineages: Some(&published.sources) }
    }
}

/// One key-ordered input, its rows in the order of `kind`.
struct Input<'pin> {
    rows: Rows<'pin>,
    page: std::vec::IntoIter<file::Row>,
    kind: PayloadKind,
    role: Role,
}

impl<'pin> Input<'pin> {
    fn new(rows: Rows<'pin>, kind: PayloadKind, role: Role) -> Self {
        Self { rows, page: Vec::new().into_iter(), kind, role }
    }

    /// A pinned file's rows of `kind`, in the file's key order, read within `allowance`.
    fn file(
        rows: raw::paged::rows::KeyRows<'pin>,
        allowance: usize,
        kind: &Kind,
        role: Role,
    ) -> Self {
        Self::new(Rows::File { rows, allowance }, file::payload_kind(kind), role)
    }

    /// The next page, empty only at the end.
    fn read(&mut self) -> Result<Option<Vec<file::Row>>, StoreError> {
        loop {
            let page = match &mut self.rows {
                Rows::File { rows, allowance } => {
                    return rows.read(*allowance);
                }
                Rows::Keys { rows, block, row } => {
                    // reason: the merge reads an input again only once its consumer has taken
                    // its last row.
                    row.shrink(row.bytes());
                    let Some((key, _key)) = rows.next().transpose()? else { return Ok(None) };
                    let bytes = key.len() + 5;
                    row.grow(bytes + size_of::<file::Row>())?;
                    vec![raw::storage(&key, *block, Some(StorageBytes::inline(&[])), bytes)?]
                }
                Rows::Indexed(indexed) => return indexed.read(),
                Rows::Generation(generation) => match generation.next()? {
                    Selected::Row(row) => vec![row],
                    Selected::Past => return Ok(None),
                    Selected::Drained => {
                        self.rows = generation.replaced()?;
                        continue;
                    }
                },
                Rows::Replaced { merge, after, _charge: _ } => loop {
                    let Some(row) = merge.next().transpose()? else { return Ok(None) };
                    if after.as_ref().is_none_or(|position| {
                        (row.key(), row.block) > (position.key.as_slice(), position.block)
                    }) {
                        *after = None;
                        break vec![row];
                    }
                },
            };
            if !page.is_empty() {
                return Ok(Some(page));
            }
        }
    }
}

impl Generation {
    /// The next selected row, `Past` once the generation moved past the entry, `Drained` once it
    /// drained.
    fn next(&mut self) -> Result<Selected, StoreError> {
        let Entry::Main(prefix) = &self.entry else {
            unreachable!("the caller builds generation sources only for main storage entries");
        };
        let generation = self.generation.upgrade();
        if self.lineage.is_none() && generation.is_none() {
            return Ok(Selected::Drained);
        }
        // reason: the merge reads an input again only once its consumer has taken its last row.
        self.row.shrink(self.row.bytes());
        loop {
            let (key, block, start) = match &self.after {
                None => (prefix.bytes(), 0, Start::At),
                Some(position) => (position.key.as_slice(), position.block, Start::After),
            };
            let place =
                crate::generation::Place { key: KeyRef::Storage { child: None, key }, block };
            let found = crate::generation::seek_held(
                self.lineage.as_deref(),
                generation.as_deref(),
                &place,
                start,
                |written_key, written_block, value| {
                    receive(
                        prefix,
                        &self.window,
                        self.budget.as_ref(),
                        &mut self.row,
                        &written_key,
                        written_block,
                        value.as_ref(),
                    )
                },
            )?;
            match found {
                Lookup::Cleared => return Ok(Selected::Drained),
                Lookup::Absent | Lookup::Found(None) => return Ok(Selected::Past),
                Lookup::Found(Some((position, row))) => {
                    self.after = Some(position);
                    if let Some(row) = row {
                        return Ok(Selected::Row(row));
                    }
                }
            }
        }
    }

    /// The files the current catalogue holds for this window in place of the drained generation.
    fn replaced(&mut self) -> Result<Rows<'static>, StoreError> {
        let published = {
            let _files_guard = self.core.files.read();
            self.core.published.load_full()
        };
        let (merge, charge) = Merge::entry(
            &self.core,
            &self.chain,
            &self.entry,
            None,
            self.window.clone(),
            // reason: the replacement outlives the publication it selects from, so its inputs
            // keep clones.
            &Selection::new(&published.published, Pin::owned),
            self.budget.as_ref(),
        )?;
        Ok(Rows::Replaced { merge: Box::new(merge), after: self.after.take(), _charge: charge })
    }
}

/// The row a generation holds at `key`, built when it is `prefix`'s own and within `window`, with
/// the position it leaves the cursor at. `None` for a key of another namespace or entry.
fn receive(
    prefix: &shukuzo_core::merkle::Key<impl AsRef<[u8]>>,
    window: &RangeInclusive<u32>,
    budget: Option<&Arc<Budget>>,
    charge: &mut shukuzo_core::memory::Charge,
    key: &KeyRef<'_>,
    block: u32,
    value: Option<&StorageBytes<&[u8]>>,
) -> Result<Option<(Position, Option<file::Row>)>, StoreError> {
    let KeyRef::Storage { child: None, key: storage_key } = *key else { return Ok(None) };
    if !storage_key.starts_with(prefix.bytes()) {
        return Ok(None);
    }
    let row = if window.contains(&block) && Entry::of(storage_key) == *prefix {
        let bytes = raw::storage_bytes(storage_key, value)?;
        let held = bytes.checked_add(size_of::<file::Row>()).ok_or(StoreError::SizeOverflow)?;
        charge.grow(held)?;
        Some(raw::storage(storage_key, block, value.copied(), bytes)?)
    } else {
        None
    };
    let held = crate::import::charge(budget, storage_key.len())?;
    Ok(Some((Position { key: Vec::from(storage_key), block, _charge: held }, row)))
}

/// A kept publication names its in-memory index; an execution streams its spilled places.
pub(crate) enum SegmentIndex {
    Kept(crate::state::index::Index),
    Spilled(Option<Arc<crate::execution::SpillKeys>>),
}

/// A file range's segments and their pins by first block, which the indexed places name.
pub(crate) struct Segments<'pin> {
    pub index: SegmentIndex,
    pub pins: BTreeMap<u32, Pin<'pin>>,
}

impl Segments<'_> {
    fn kept_keys(&self, entry: &Entry) -> Option<&crate::state::index::KeyIndex> {
        match &self.index {
            SegmentIndex::Kept(index) => index.keys(entry),
            SegmentIndex::Spilled(_) => None,
        }
    }

    pub(crate) fn is_empty(&self, entry: &Entry) -> Result<bool, StoreError> {
        match &self.index {
            SegmentIndex::Kept(index) => {
                Ok(index.keys(entry).is_none_or(rpds::RedBlackTreeMap::is_empty))
            }
            SegmentIndex::Spilled(None) => Ok(true),
            SegmentIndex::Spilled(Some(index)) => {
                let mut empty = true;
                index.each(entry, |_, place| {
                    empty = !self.pins.contains_key(&place.segment);
                    Ok(empty)
                })?;
                Ok(empty)
            }
        }
    }
}

/// The rows a closing's observers read, in key and block order.
pub(crate) type Observe<'observer> = dyn FnMut(&file::Row) -> Result<(), StoreError> + 'observer;

/// One entry's region of a file range, merged from its kept segments through their key index.
/// Each key's places are read in segment order, one segment at a time: an array place names its
/// array, and an inline place's versions stream from its segment's Keys entry, a page at a time.
/// Rows are built only for observers.
pub(crate) struct Merged<'segments, 'observer, 'callback> {
    pub segments: &'segments Segments<'segments>,
    pub entry: &'segments Entry,
    /// The region's first block.
    pub from: u32,
    /// What one segment reader and one built row may hold.
    pub allowance: usize,
    pub observe: Option<&'observer mut Observe<'callback>>,
}

impl<'segments> Merged<'segments, '_, '_> {
    fn reader<'opened>(
        opened: &'opened mut Option<(u32, raw::Pages<'segments>)>,
        segment: u32,
        pin: &'segments Pin<'segments>,
        allowance: usize,
    ) -> Result<&'opened mut raw::Pages<'segments>, StoreError> {
        if opened.as_ref().is_none_or(|(held, _)| *held != segment) {
            // The old reader ends before its replacement takes the one-reader allowance.
            *opened = None;
            *opened = Some((segment, pin.raw(allowance)?));
        }
        Ok(&mut opened.as_mut().expect("the segment reader was just opened").1)
    }

    /// One key's array in a kept segment: its present blocks go to `merging`, and each version to
    /// the observer.
    fn array_place(
        &mut self,
        opened: &mut Option<(u32, raw::Pages<'segments>)>,
        pin: &'segments Pin<'segments>,
        key: &[u8],
        place: &crate::state::index::KeyLocation,
        array: raw::paged::Place,
        merging: &mut raw::paged::Merging<'_, '_>,
    ) -> Result<(), StoreError> {
        let segment = raw::paged::SEGMENT;
        let start = (place.segment / segment + array.segment) * segment;
        let present = match (&mut self.observe, array.full) {
            (None, true) => u32::MAX,
            (None, false) => {
                Self::reader(opened, place.segment, pin, self.allowance)?.array_blocks(array)?
            }
            (Some(observe), _) => {
                let pages = Self::reader(opened, place.segment, pin, self.allowance)?;
                let present = pages.array_blocks(array)?;
                for bit in (0..segment).filter(|bit| (present & 1_u32.unbounded_shl(*bit)) != 0) {
                    let selected = pages
                        .select_array(array, start + bit)?
                        .expect("the array holds a version at each present block");
                    let row = pages.row::<file::Row>(key, &selected, self.allowance)?;
                    observe(&row)?;
                }
                present
            }
        };
        merging.array(start / segment - self.from / segment, array.slot, present)
    }

    /// One key's inline versions in a kept segment, streamed to `merging` a page at a time.
    fn inline_place(
        &mut self,
        opened: &mut Option<(u32, raw::Pages<'segments>)>,
        pin: &'segments Pin<'segments>,
        place: &crate::state::index::KeyLocation,
        merging: &mut raw::paged::Merging<'_, '_>,
    ) -> Result<(), StoreError> {
        let pages = Self::reader(opened, place.segment, pin, self.allowance)?;
        let mut run = pages.run_at(place.at)?;
        for version in 0..run.inline() {
            if let Some(observe) = &mut self.observe {
                let row = run.row::<file::Row>(version, self.allowance)?;
                observe(&row)?;
                merging.row(&row)?;
                continue;
            }
            let (block, len) = run.inline_version(version);
            merging.version(block, len)?;
            let mut part = 0;
            while let Some(share) = run.inline_part(version, part)? {
                // reason: a share's range lies within its page.
                merging.part(share.page.get(share.range).expect("a share lies within its page"))?;
                part += 1;
            }
        }
        Ok(())
    }

    fn place(
        &mut self,
        opened: &mut Option<(u32, raw::Pages<'segments>)>,
        key: &[u8],
        place: &crate::state::index::KeyLocation,
        merging: &mut raw::paged::Merging<'_, '_>,
    ) -> Result<(), StoreError> {
        let Some(pin) = self.segments.pins.get(&place.segment) else {
            return Err(StoreError::MissingSegment { block: place.segment });
        };
        match place.array {
            Some(array) => self.array_place(opened, pin, key, place, array, merging),
            None => self.inline_place(opened, pin, place, merging),
        }
    }
}

impl Merged<'_, '_, '_> {
    /// Streams each key's versions from the kept segments to `merging`, in key order.
    pub(crate) fn entries(
        &mut self,
        merging: &mut raw::paged::Merging<'_, '_>,
    ) -> Result<(), StoreError> {
        let mut opened = None;
        match &self.segments.index {
            SegmentIndex::Kept(index) => {
                let Some(keys) = index.keys(self.entry) else { return Ok(()) };
                for (key, places) in keys.iter() {
                    merging.key(key)?;
                    for place in places.iter() {
                        self.place(&mut opened, key, place, merging)?;
                    }
                }
            }
            SegmentIndex::Spilled(Some(index)) => {
                let mut previous: Option<Vec<u8>> = None;
                index.each(self.entry, |key, place| {
                    if !self.segments.pins.contains_key(&place.segment) {
                        return Ok(true);
                    }
                    if previous.as_deref() != Some(key) {
                        merging.key(key)?;
                        let previous = previous.get_or_insert_with(Vec::new);
                        previous.clear();
                        previous.extend_from_slice(key);
                    }
                    self.place(&mut opened, key, place, merging)?;
                    Ok(true)
                })?;
            }
            SegmentIndex::Spilled(None) => {}
        }
        Ok(())
    }

    /// Copies each kept segment's array pages in segment order. A segment's arrays name its
    /// file range segment alone: a kept segment with arrays shares its blocks' segment with no
    /// other kept segment of its entry, as generations and spills end at segment boundaries.
    pub(crate) fn arrays(
        &self,
        copying: &mut raw::paged::Copying<'_, '_>,
    ) -> Result<(), StoreError> {
        let segment = raw::paged::SEGMENT;
        let mut previous: Option<(RangeInclusive<u32>, bool)> = None;
        for pin in self.segments.pins.values() {
            let blocks = pin.declared_range().blocks();
            let mut pages = pin.raw(self.allowance)?;
            let arrays = pages.descriptor().counts.arrays != 0;
            if let Some((before, held)) = &previous
                && before.end() / segment == blocks.start() / segment
                && (*held || arrays)
            {
                return Err(StoreError::RecordMismatch);
            }
            copying.segment(&mut pages)?;
            previous = Some((blocks, arrays));
        }
        Ok(())
    }
}

pub(crate) struct Merge<'pin> {
    inputs: Vec<Input<'pin>>,
    heads: BinaryHeap<Reverse<Head>>,
    pending: Option<usize>,
}

/// Where one entry's changes within a window are kept.
struct Inputs<'pin> {
    pins: Vec<(RangeInclusive<u32>, Pin<'pin>)>,
    indexed: BTreeMap<u32, (Segments<'pin>, RangeInclusive<u32>)>,
    generations: Vec<Input<'pin>>,
}

/// Adds `pin`, the kept segment starting at `start`, to the input of the file range `index`
/// covers, which then reaches the end of `blocks`.
fn keep_segment<'pin>(
    indexed: &mut BTreeMap<u32, (Segments<'pin>, RangeInclusive<u32>)>,
    index: &crate::state::index::Index,
    blocks: RangeInclusive<u32>,
    start: u32,
    pin: Pin<'pin>,
) {
    let (segments, covered) = match indexed.entry(index.blocks().0) {
        std::collections::btree_map::Entry::Occupied(held) => held.into_mut(),
        std::collections::btree_map::Entry::Vacant(vacant) => vacant.insert((
            Segments { index: SegmentIndex::Kept(index.clone()), pins: BTreeMap::new() },
            blocks.clone(),
        )),
    };
    *covered = *covered.start()..=*blocks.end();
    let _ = segments.pins.insert(start, pin);
}

fn owning_lineage(
    published: &crate::store::Published,
    lineages: &crate::store::IndexedRanges,
    generation: &Arc<crate::generation::Generation>,
) -> Arc<crate::state::Lineage> {
    // reason: constructing a committed publication captures one lineage per generation.
    let mut paired = published.generations.iter().zip(lineages);
    let (_, (_, _, lineage)) = paired
        .find(|(live, _)| Arc::ptr_eq(&live.generation, generation))
        .expect("a selected generation belongs to the committed publication");
    Arc::clone(lineage)
}

/// What one pin's reader and its rows may hold: the larger of its row bound, page and read size.
fn pin_allowance(pin: &Pin<'_>, budget: Option<&Arc<Budget>>) -> Result<usize, StoreError> {
    let bounds = pin.row_bounds(budget)?;
    Ok(bounds.maximum.max(bounds.page).max(pin.read_bytes()?))
}

impl<'pin> Merge<'pin> {
    pub(crate) fn allocation_bytes(inputs: usize) -> Result<usize, StoreError> {
        let Some(bytes) = inputs.checked_mul(size_of::<Input<'static>>() + size_of::<Head>())
        else {
            return Err(StoreError::SizeOverflow);
        };
        Ok(bytes)
    }

    pub(crate) fn bounds<'pins>(
        pins: impl IntoIterator<Item = &'pins Pin<'pins>>,
        budget: Option<&Arc<Budget>>,
    ) -> Result<(usize, usize), StoreError> {
        let mut row = 0;
        let mut input = 0;
        for pin in pins {
            let bytes = pin.read_bytes()?;
            let bounds = pin.row_bounds(budget)?;
            row = row.max(bounds.maximum);
            input = input.max(bounds.page).max(bytes);
        }
        Ok((row, input))
    }

    /// Merges each pin's rows within its window, every pin holding rows of one kind and so one key
    /// order. The caller charges `allowance` per input and `allocation_bytes` for the whole
    /// operation.
    pub(crate) fn files(
        pins: &'pin [(RangeInclusive<u32>, Pin<'_>)],
        allowance: usize,
    ) -> Result<Self, StoreError> {
        let mut inputs = Vec::with_capacity(pins.len());
        for (window, pin) in pins {
            inputs.push(Input::file(
                pin.scan_keys(allowance, window.clone(), None)?,
                allowance,
                pin.kind(),
                Role::Change,
            ));
        }
        Self::new(inputs)
    }

    /// Merges `entry`'s `base` rows, if any, with its changes within `window` from the sources a
    /// chronological cursor selects at each block of `published`: kept changes files, segments
    /// and generations. Returns the charge of the opened inputs.
    /// Each input borrows its identity from `published`, or keeps what `hold` gives a holder
    /// outliving it.
    pub(crate) fn entry(
        core: &Arc<Core>,
        chain: &H256,
        entry: &Entry,
        base: Option<Parent<'pin>>,
        window: RangeInclusive<u32>,
        selection: &Selection<'_, 'pin>,
        budget: Option<&Arc<Budget>>,
    ) -> Result<(Self, shukuzo_core::memory::Charge), StoreError> {
        let Inputs { pins, indexed, generations } =
            Self::sources(core, chain, entry, &window, selection, budget)?;
        // Each file input holds its own reader and page: one input's larger region charges only
        // that input, so the charge is the sum of what the open inputs hold.
        // A reconstructed base charges each row it builds as it reads it.
        let base = match base {
            Some(Parent::Snapshot { pin, point }) => {
                let held = pin_allowance(&pin, budget)?;
                Some((Parent::Snapshot { pin, point }, held))
            }
            Some(keys @ Parent::Keys { rows: _, point: _ }) => Some((keys, 0)),
            None => None,
        };
        let mut sized_pins = Vec::with_capacity(pins.len());
        for (blocks, pin) in pins {
            let held = pin_allowance(&pin, budget)?;
            sized_pins.push((blocks, held, pin));
        }
        // An indexed range's input holds one segment's reader and rows at a time, so it charges
        // its largest segment's allowance whatever the number of its segments.
        let mut sized_indexed = Vec::with_capacity(indexed.len());
        for (segments, covered) in indexed.into_values() {
            let mut held = 0;
            for pin in segments.pins.values() {
                held = held.max(pin_allowance(pin, budget)?);
            }
            sized_indexed.push((segments, covered, held));
        }
        let count = sized_pins.len()
            + sized_indexed.len()
            + generations.len()
            + usize::from(base.is_some());
        let sizes = sized_pins
            .iter()
            .map(|(_, allowance, _)| *allowance)
            .chain(sized_indexed.iter().map(|(_, _, allowance)| *allowance))
            .chain(base.as_ref().map(|(_, allowance)| *allowance));
        let mut held = Self::allocation_bytes(count)?;
        for size in sizes {
            let Some(sum) = held.checked_add(size) else { return Err(StoreError::SizeOverflow) };
            held = sum;
        }
        let charge = crate::import::charge(budget, held)?;
        let mut inputs = Vec::with_capacity(count);
        Self::push_base(&mut inputs, base, budget)?;
        Self::push_pins(&mut inputs, sized_pins)?;
        Self::push_indexed(&mut inputs, sized_indexed, entry);
        inputs.extend(generations);
        Ok((Self::new(inputs)?, charge))
    }

    /// The kept files, segments and generations holding `entry`'s changes within `window`, as the
    /// chronological cursor selects them at each block of `published`.
    fn sources(
        core: &Arc<Core>,
        chain: &H256,
        entry: &Entry,
        window: &RangeInclusive<u32>,
        selection: &Selection<'_, 'pin>,
        budget: Option<&Arc<Budget>>,
    ) -> Result<Inputs<'pin>, StoreError> {
        let Selection { published, hold, lineages } = *selection;
        let Entry::Main(_) = entry else {
            unreachable!("the caller merges only main storage entries");
        };
        let entry_kind = (Kind::Storage(file::Storage::Changes(entry.clone())), 0);
        let mut pins = Vec::new();
        let mut indexed = BTreeMap::new();
        let mut generations = Vec::new();
        let _files_guard = if lineages.is_none() { Some(core.files.read()) } else { None };
        let mut next = *window.start();
        while let Some((source, blocks)) = crate::import::cursor::source(
            &entry_kind,
            window,
            next,
            crate::import::Direction::Forward,
            published,
        ) {
            let end = *blocks.end();
            match source {
                crate::import::cursor::Source::File { kind, record }
                    if matches!(record.record().range, Range::Segment(_))
                        && let Some(index) = crate::state::index::covering(
                            &published.indexes,
                            *record.record().range.blocks().start(),
                        ) =>
                {
                    // reason: an indexed range's segments are one input, through their key
                    // index.
                    let pin = hold(record.held(chain, &kind));
                    keep_segment(
                        &mut indexed,
                        index,
                        blocks,
                        *record.record().range.blocks().start(),
                        pin,
                    );
                }
                crate::import::cursor::Source::File { kind, record } => {
                    pins.push((blocks, hold(record.held(chain, &kind))));
                }
                crate::import::cursor::Source::Generation(generation) => {
                    let lineage =
                        lineages.map(|lineages| owning_lineage(published, lineages, &generation));
                    generations.push(Input::new(
                        Rows::Generation(Box::new(Generation {
                            core: Arc::clone(core),
                            chain: *chain,
                            generation: Arc::downgrade(&generation),
                            lineage,
                            entry: entry.clone(),
                            window: blocks,
                            after: None,
                            row: crate::import::charge(budget, 0)?,
                            budget: budget.cloned(),
                        })),
                        PayloadKind::Storage,
                        Role::Change,
                    ));
                }
                crate::import::cursor::Source::Bodies | crate::import::cursor::Source::Snapshot => {
                    unreachable!(
                        "the caller passes only file or generation sources for storage changes"
                    );
                }
            }
            match end.checked_add(1) {
                Some(after) if after <= *window.end() => next = after,
                Some(_) | None => break,
            }
        }
        Ok(Inputs { pins, indexed, generations })
    }

    fn push_base(
        inputs: &mut Vec<Input<'pin>>,
        base: Option<(Parent<'pin>, usize)>,
        budget: Option<&Arc<Budget>>,
    ) -> Result<(), StoreError> {
        match base {
            Some((Parent::Snapshot { pin, point }, allowance)) => {
                let kind = pin.kind().clone();
                let rows = (*pin).into_scan_keys(allowance, point..=point, None)?;
                inputs.push(Input::file(rows, allowance, &kind, Role::Base));
            }
            Some((Parent::Keys { rows, point }, _)) => inputs.push(Input::new(
                Rows::Keys { rows, block: point, row: crate::import::charge(budget, 0)? },
                PayloadKind::Storage,
                Role::Base,
            )),
            None => {}
        }
        Ok(())
    }

    fn push_pins(
        inputs: &mut Vec<Input<'pin>>,
        sized_pins: Vec<(RangeInclusive<u32>, usize, Pin<'pin>)>,
    ) -> Result<(), StoreError> {
        for (blocks, allowance, pin) in sized_pins {
            let kind = pin.kind().clone();
            inputs.push(Input::file(
                pin.into_scan_keys(allowance, blocks, None)?,
                allowance,
                &kind,
                Role::Change,
            ));
        }
        Ok(())
    }

    fn push_indexed(
        inputs: &mut Vec<Input<'pin>>,
        sized_indexed: Vec<(Segments<'pin>, RangeInclusive<u32>, usize)>,
        entry: &Entry,
    ) {
        for (segments, covered, allowance) in sized_indexed {
            let at = segments
                .kept_keys(entry)
                .and_then(|keys| keys.keys().next())
                .map(|key| (key.clone(), 0, 0));
            inputs.push(Input::new(
                Rows::Indexed(Box::new(Indexed {
                    segments,
                    entry: entry.clone(),
                    window: covered,
                    allowance,
                    at,
                })),
                PayloadKind::Storage,
                Role::Change,
            ));
        }
    }

    /// Merges `inputs`, which deliver rows in one key order, from their first rows.
    fn new(inputs: Vec<Input<'pin>>) -> Result<Self, StoreError> {
        assert!(
            !inputs.array_windows::<2>().any(|[first, second]| first.kind != second.kind),
            "the inputs are built for one key order by their one caller"
        );
        let heads = BinaryHeap::with_capacity(inputs.len());
        let mut merge = Self { inputs, heads, pending: None };
        for input in 0..merge.inputs.len() {
            merge.push(input)?;
        }
        Ok(merge)
    }

    fn push(&mut self, input: usize) -> Result<(), StoreError> {
        let source = self.inputs.get_mut(input).expect("the input index is below the input count");
        loop {
            if let Some(row) = source.page.next() {
                // reason: the one validation of the row's key, under its input's kind.
                let _ = key_order(source.kind, row.key(), row.key())?;
                self.heads.push(Reverse(Head { row, role: source.role, input }));
                return Ok(());
            }
            source.page = match source.read()? {
                Some(page) => page.into_iter(),
                None => return Ok(()),
            };
        }
    }

    /// The next row in key, block, role and input order, with its input's role.
    pub(crate) fn next_role(&mut self) -> Option<Result<(file::Row, Role), StoreError>> {
        if let Some(input) = self.pending.take()
            && let Err(error) = self.push(input)
        {
            return Some(Err(error));
        }
        let Reverse(head) = self.heads.pop()?;
        self.pending = Some(head.input);
        Some(Ok((head.row, head.role)))
    }
}

impl Iterator for Merge<'_> {
    type Item = Result<file::Row, StoreError>;
    fn next(&mut self) -> Option<Self::Item> {
        self.next_role().map(|row| row.map(|(row, _)| row))
    }
}

#[cfg(test)]
mod tests {
    use super::Rows;
    use crate::Store;
    use crate::close::merge::Merge;
    use crate::file::{self, Kind, Range, raw};
    use crate::pin::Pin;
    use core::ops::RangeInclusive;
    use shukuzo_core::merkle::{Entry, StorageBytes};

    impl Merge<'_> {
        /// The payload units the merged file inputs decoded and the pages they took from the
        /// store's cache.
        pub(crate) fn unit_decodes(&self) -> [u64; 2] {
            self.inputs
                .iter()
                .map(|input| match &input.rows {
                    Rows::File { rows, allowance: _ } => {
                        [rows.reads().unit_decodes, rows.reads().cache_hits]
                    }
                    Rows::Replaced { merge, after: _, _charge: _ } => merge.unit_decodes(),
                    Rows::Keys { rows: _, block: _, row: _ }
                    | Rows::Generation(_)
                    | Rows::Indexed(_) => [0; 2],
                })
                .fold([0; 2], |sum, reads| [sum[0] + reads[0], sum[1] + reads[1]])
        }
    }

    /// The inputs each test merges: eight segments of one entry.
    const INPUTS: usize = 8;

    fn kind() -> Kind {
        Kind::Storage(file::Storage::Changes(Entry::Main(Entry::of(&[0x10; 32]).into_owned())))
    }

    fn rows(
        keys: core::ops::Range<u32>,
        blocks: RangeInclusive<u32>,
        value: &[u8],
    ) -> Vec<raw::Row> {
        keys.flat_map(|key| {
            let key = [&[0x10_u8; 32][..], &key.to_be_bytes()].concat();
            blocks.clone().map(move |block| {
                raw::storage(&key, block, Some(StorageBytes::inline(value)), file::READ_BYTES)
                    .unwrap()
            })
        })
        .collect()
    }

    /// The segment holding `rows` over `blocks`, written as a small close writes one and pinned
    /// as the source at `at` without a catalogue row, so inputs sharing blocks need no key of
    /// their own.
    fn pinned(
        store: &Store,
        at: u32,
        blocks: RangeInclusive<u32>,
        rows: &[raw::Row],
    ) -> (RangeInclusive<u32>, Pin<'static>) {
        let mut output = tempfile::NamedTempFile::new().unwrap();
        let claim = crate::tests::write_file(
            output.as_file_mut(),
            (store, &kind(), &Range::Changes(blocks.clone())),
            rows,
            64 << 20,
        )
        .unwrap();
        let _ =
            std::fs::copy(output.path(), store.core().directory.join(claim.file.name())).unwrap();
        let record = file::Record {
            file: claim.file,
            range: Range::Segment(blocks.clone()),
            crc: claim.footer_crc,
            writes: file::LogicalWrites::default(),
        };
        let pin =
            crate::pin::open_row(store.core(), &store.chain().genesis_hash(), &kind(), at, &record)
                .unwrap();
        (blocks, pin)
    }

    /// The range merge's rows over `pins`, each read within its window.
    fn merged(pins: &[(RangeInclusive<u32>, Pin<'static>)]) -> Vec<raw::Row> {
        let (maximum, input) = Merge::bounds(pins.iter().map(|(_, pin)| pin), None).unwrap();
        let mut merge = Merge::files(pins, maximum.max(input)).unwrap();
        merge.by_ref().collect::<Result<Vec<_>, _>>().unwrap()
    }

    /// Dictionary sampling opens one segment reader, independent of how many keys it holds.
    #[test]
    fn sampling_reuses_the_segment_reader_across_keys() {
        let mut opened = Vec::new();
        for keys in [64, 1024] {
            let directory = shukuzo_test_utils::directory::scratch();
            let store = crate::store::tests::open(
                directory.path(),
                &[shukuzo_test_support::spec::small_genesis()],
            );
            let blocks = 32..=32;
            let (_, pin) = pinned(&store, 32, blocks.clone(), &rows(0..keys, blocks.clone(), b"v"));
            let hash = pin.file().hash();
            let Kind::Storage(file::Storage::Changes(entry)) = kind() else {
                unreachable!("storage segment")
            };
            let allowance = file::READ_BYTES;
            let mut index = crate::state::index::Index::of(32, 32);
            index.extend(&entry, &blocks, &mut pin.raw(allowance).unwrap()).unwrap();
            let segments = super::Segments {
                index: super::SegmentIndex::Kept(index),
                pins: std::collections::BTreeMap::from([(32, pin)]),
            };
            let range = Range::Changes(32..=63);
            let binding = file::packed::Binding {
                chain: store.chain().genesis_hash(),
                kind: file::packed::Kind::Changes,
                range: range.clone(),
            };
            let bytes = binding.bytes(32);
            let mut output = tempfile::NamedTempFile::new().unwrap();
            let packed = file::packed::Packed::new(
                output.as_file_mut(),
                directory.path(),
                &bytes,
                binding.domain(),
                0,
            )
            .unwrap();
            let counts = raw::tests::reads::Sink::new(1);
            counts.count();
            let packed = packed
                .train_keys(|sampling| {
                    sampling.region(
                        file::payload_kind(&kind()),
                        file::domain(&kind(), &range),
                        raw::paged::Source::Merged(super::Merged {
                            segments: &segments,
                            entry: &entry,
                            from: 32,
                            allowance,
                            observe: None,
                        }),
                    )
                })
                .unwrap();
            drop(packed);
            let opens = counts.of(hash).opens;
            println!("sample keys={keys} region_reader_opens={opens}");
            opened.push(opens);
        }
        assert_eq!(opened, [1, 1], "one segment reader serves every key in its pass");
    }

    /// Eight disjoint one-block segments merge into their rows in key and block order.
    #[test]
    fn closing_merges_disjoint_segments() {
        let directory = shukuzo_test_utils::directory::scratch();
        let store = crate::store::tests::open(
            directory.path(),
            &[shukuzo_test_support::spec::small_genesis()],
        );
        let value = vec![7_u8; 16 << 10];
        let keys = 24;
        let pins = (1..=INPUTS as u32)
            .map(|number| {
                pinned(&store, number, number..=number, &rows(0..keys, number..=number, &value))
            })
            .collect::<Vec<_>>();
        assert_eq!(merged(&pins), rows(0..keys, 1..=INPUTS as u32, &value));
    }

    /// Eight segments over the same four blocks, each holding complete four-version runs of its
    /// own keys, merge into every run in key order.
    #[test]
    fn closing_merges_overlapping_segments() {
        let directory = shukuzo_test_utils::directory::scratch();
        let store = crate::store::tests::open(
            directory.path(),
            &[shukuzo_test_support::spec::small_genesis()],
        );
        let value = vec![7_u8; 8 << 10];
        let keys = 12;
        let pins = (0..INPUTS as u32)
            .map(|input| {
                pinned(
                    &store,
                    input + 1,
                    1..=4,
                    &rows(input * keys..(input + 1) * keys, 1..=4, &value),
                )
            })
            .collect::<Vec<_>>();
        let actual = merged(&pins);
        assert_eq!(actual.len(), INPUTS * keys as usize * 4);
        assert_eq!(actual, rows(0..INPUTS as u32 * keys, 1..=4, &value));
    }
}
