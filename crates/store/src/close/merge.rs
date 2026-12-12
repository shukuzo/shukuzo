use crate::StoreError;
use crate::file::raw::{KeyRow, PayloadKind};
use crate::file::{self, Kind, Range, raw};
use crate::pin::Pin;
use crate::state::held::{Branch, Cursor, Place, Trie};
use crate::state::kept;
use core::cmp::{Ordering, Reverse};
use core::ops::{Bound, RangeInclusive};
use shukuzo_core::memory::Budget;
use shukuzo_core::merkle::{Entry, StorageBytes};
use sp_core::H256;
use std::collections::{BTreeMap, BinaryHeap, btree_map};
use std::sync::Arc;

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
        // reason: every input shares one kind, whose keys order by their bytes; the writer
        // refuses a Merkle key that is not a canonical entry.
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
    /// One storage entry's held rows within a window.
    Held(Box<Held<'pin>>),
    /// An unapplied file range's kept segments as one input, through their key index.
    Indexed(Box<Indexed<'pin>>),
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
    /// The keys whose versions are read, the others passed over before their segment opens.
    keys: Option<&'pin Keys<'pin>>,
}

impl Indexed<'_> {
    /// The next rows, in key and block order; `None` past the last key.
    fn read(&mut self) -> Result<Option<Vec<file::Row>>, StoreError> {
        let Some(keys) = self.segments.kept_keys(&self.entry) else { return Ok(None) };
        loop {
            let Some((key, place, version)) = self.at.take() else { return Ok(None) };
            // reason: positions are taken only from the index's own keys.
            let places = keys.get(&key).expect("positions come from index keys");
            let passed = place == 0 && version == 0 && !wanted(self.keys, &key)?;
            let Some(held) = places.get(place).filter(|_| !passed) else {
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
            let (mut pages, mut decoding) =
                (pin.raw(self.allowance)?, raw::paged::Decoding::default());
            // The allowance holds the segment's reader, which stays open while the rows are
            // built; the rows, each with its key and its place in their vector, take the rest.
            let output = self.allowance.saturating_sub(pages.row_required()?);
            let mut run = pages.run_at(&mut decoding, held.at)?;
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

/// One storage entry's held rows within a window, in key order, each key's oldest first.
struct Held<'pin> {
    /// The held part of the state after the window's last block.
    branch: Arc<Branch>,
    cursor: Cursor,
    entry: Entry,
    window: RangeInclusive<u32>,
    /// The writes still to hand out of the last key read, newest first.
    places: Vec<Place>,
    /// The charge of the cursor and of `places`.
    charge: shukuzo_core::memory::Charge,
    /// The charge of the last row built, held until the merge's consumer has taken it.
    row: shukuzo_core::memory::Charge,
    /// The keys whose writes are read.
    keys: Option<&'pin Keys<'pin>>,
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
    committed: &'published crate::store::Committed,
    hold: fn(Pin<'published>) -> Pin<'pin>,
    keys: Option<&'pin Keys<'pin>>,
}

impl<'published, 'pin> Selection<'published, 'pin> {
    /// The selection of `committed`, each pin of it held through `hold`.
    pub(crate) const fn new(
        committed: &'published crate::store::Committed,
        hold: fn(Pin<'published>) -> Pin<'pin>,
    ) -> Self {
        Self { committed, hold, keys: None }
    }

    /// The selection of only the keys `keys` wants, decided before any of a key's versions is
    /// read where the source can pass over a key unread.
    pub(crate) const fn only(self, keys: &'pin Keys<'pin>) -> Self {
        Self { committed: self.committed, hold: self.hold, keys: Some(keys) }
    }
}

/// Whether a merge reads a key's versions.
pub(crate) type Keys<'keys> = dyn Fn(&[u8]) -> Result<bool, StoreError> + 'keys;

/// Whether `keys`, if any, wants `key`.
fn wanted(keys: Option<&Keys<'_>>, key: &[u8]) -> Result<bool, StoreError> {
    match keys {
        Some(keys) => keys(key),
        None => Ok(true),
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
                Rows::Held(held) => return Ok(held.next()?.map(|row| vec![row])),
            };
            if !page.is_empty() {
                return Ok(Some(page));
            }
        }
    }
}

impl<'pin> Held<'pin> {
    /// The rows of `entry`, a main storage entry, that `branch` holds within `window`.
    fn new(
        branch: &Arc<Branch>,
        entry: &Entry,
        window: RangeInclusive<u32>,
        keys: Option<&'pin Keys<'pin>>,
        budget: Option<&Arc<Budget>>,
    ) -> Result<Self, StoreError> {
        let Entry::Main(prefix) = entry else {
            unreachable!("the caller builds held sources only for main storage entries");
        };
        let charge = crate::import::charge(budget, Cursor::BYTES)?;
        Ok(Self {
            branch: Arc::clone(branch),
            cursor: branch.cursor(Trie::Main, &Bound::Included(prefix.bytes())),
            entry: entry.clone(),
            window,
            places: Vec::new(),
            charge,
            row: crate::import::charge(budget, 0)?,
            keys,
        })
    }

    /// The next row of the entry within the window, or none past the entry's last.
    fn next(&mut self) -> Result<Option<file::Row>, StoreError> {
        let Entry::Main(prefix) = &self.entry else {
            unreachable!("the caller builds held sources only for main storage entries");
        };
        // reason: the merge reads an input again only once its consumer has taken its last row.
        self.row.shrink(self.row.bytes());
        loop {
            if let Some(place) = self.places.pop() {
                let changes = self.branch.changes(place);
                let key = changes.storage_key(place.item());
                let value = crate::generation::value(changes, place.item());
                let bytes = raw::storage_bytes(key, value.as_ref())?;
                let built =
                    bytes.checked_add(size_of::<file::Row>()).ok_or(StoreError::SizeOverflow)?;
                self.row.grow(built)?;
                return raw::storage(key, place.number(), value, bytes).map(Some);
            }
            let Some((key, newest)) = self.cursor.write() else { return Ok(None) };
            if !key.starts_with(prefix.bytes()) {
                return Ok(None);
            }
            let read = Entry::of(key) == *prefix && wanted(self.keys, key)?;
            self.cursor.advance();
            if !read {
                continue;
            }
            for place in self.branch.history(newest, *self.window.start()) {
                if place.number() <= *self.window.end() {
                    self.charge.reserve(&mut self.places, 1)?;
                    self.places.push(place);
                }
            }
        }
    }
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
                let keyless = index.keys(entry).is_none_or(rpds::RedBlackTreeMap::is_empty);
                // reason: the key index names every kept segment's keys; a kept segment it names
                // none of would write no region and stay in the catalogue.
                if keyless && !self.pins.is_empty() {
                    return Err(StoreError::MissingRecord);
                }
                Ok(keyless)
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
/// Each key's places are read in segment order, each segment through its own reader: an array
/// place names its array, and an inline place's versions stream from its segment's Keys entry, a
/// page at a time. Rows are built only for observers.
pub(crate) struct Merged<'segments, 'observer, 'callback> {
    pub segments: &'segments Segments<'segments>,
    pub entry: &'segments Entry,
    /// The region's first block.
    pub from: u32,
    /// What each segment reader and one built row may hold.
    pub allowance: usize,
    pub observe: Option<&'observer mut Observe<'callback>>,
}

/// The segment readers a pass opens, by first block, and the one decoding they use in turn.
#[derive(Default)]
pub(crate) struct Readers<'pin> {
    pages: BTreeMap<u32, raw::Pages<'pin>>,
    decoding: raw::paged::Decoding,
}

impl<'pin> Readers<'pin> {
    /// The reader of the segment starting at `segment`, opened by `open` first when none is, and
    /// the decoding it uses.
    pub(crate) fn reader(
        &mut self,
        segment: u32,
        open: impl FnOnce() -> Result<raw::Pages<'pin>, StoreError>,
    ) -> Result<(&mut raw::Pages<'pin>, &mut raw::paged::Decoding), StoreError> {
        let pages = match self.pages.entry(segment) {
            btree_map::Entry::Occupied(held) => held.into_mut(),
            btree_map::Entry::Vacant(vacant) => vacant.insert(open()?),
        };
        Ok((pages, &mut self.decoding))
    }
}

impl<'segments> Merged<'segments, '_, '_> {
    /// One key's array in a kept segment: its present blocks go to `merging`, and each version to
    /// the observer.
    fn array_place(
        &mut self,
        readers: &mut Readers<'segments>,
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
                let (pages, decoding) =
                    readers.reader(place.segment, || pin.raw(self.allowance))?;
                pages.array_blocks(decoding, array)?
            }
            (Some(observe), _) => {
                let (pages, decoding) =
                    readers.reader(place.segment, || pin.raw(self.allowance))?;
                let present = pages.array_blocks(decoding, array)?;
                for bit in (0..segment).filter(|bit| (present & 1_u32.unbounded_shl(*bit)) != 0) {
                    let selected = pages
                        .select_array(decoding, array, start + bit)?
                        .expect("the array holds a version at each present block");
                    let row = pages.row::<file::Row>(decoding, key, &selected, self.allowance)?;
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
        readers: &mut Readers<'segments>,
        pin: &'segments Pin<'segments>,
        place: &crate::state::index::KeyLocation,
        merging: &mut raw::paged::Merging<'_, '_>,
    ) -> Result<(), StoreError> {
        let (pages, decoding) = readers.reader(place.segment, || pin.raw(self.allowance))?;
        let mut run = pages.run_at(decoding, place.at)?;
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
        readers: &mut Readers<'segments>,
        key: &[u8],
        place: &crate::state::index::KeyLocation,
        merging: &mut raw::paged::Merging<'_, '_>,
    ) -> Result<(), StoreError> {
        let Some(pin) = self.segments.pins.get(&place.segment) else {
            return Err(StoreError::MissingSegment { block: place.segment });
        };
        match place.array {
            Some(array) => self.array_place(readers, pin, key, place, array, merging),
            None => self.inline_place(readers, pin, place, merging),
        }
    }
}

impl Merged<'_, '_, '_> {
    /// Streams each key's versions from the kept segments to `merging`, in key order.
    pub(crate) fn entries(
        &mut self,
        merging: &mut raw::paged::Merging<'_, '_>,
    ) -> Result<(), StoreError> {
        let mut readers = Readers::default();
        match &self.segments.index {
            SegmentIndex::Kept(index) => {
                let Some(keys) = index.keys(self.entry) else { return Ok(()) };
                for (key, places) in keys.iter() {
                    merging.key(key)?;
                    for place in places.iter() {
                        self.place(&mut readers, key, place, merging)?;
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
                    self.place(&mut readers, key, place, merging)?;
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
            let pages = pin.raw(self.allowance)?;
            let arrays = pages.descriptor().counts.arrays != 0;
            if let Some((before, held)) = &previous
                && before.end() / segment == blocks.start() / segment
                && (*held || arrays)
            {
                return Err(StoreError::RecordMismatch);
            }
            copying.segment(&pages)?;
            previous = Some((blocks, arrays));
        }
        Ok(())
    }
}

pub(crate) struct Merge<'pin> {
    inputs: Vec<Input<'pin>>,
    heads: BinaryHeap<Reverse<Head>>,
    pending: Option<usize>,
    keys: Option<&'pin Keys<'pin>>,
}

/// Where one entry's changes within a window are kept.
struct Inputs<'pin> {
    pins: Vec<(RangeInclusive<u32>, Pin<'pin>)>,
    indexed: BTreeMap<u32, (Segments<'pin>, RangeInclusive<u32>)>,
    held: Option<Input<'pin>>,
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
        btree_map::Entry::Occupied(held) => held.into_mut(),
        btree_map::Entry::Vacant(vacant) => vacant.insert((
            Segments { index: SegmentIndex::Kept(index.clone()), pins: BTreeMap::new() },
            blocks.clone(),
        )),
    };
    *covered = *covered.start()..=*blocks.end();
    let _ = segments.pins.insert(start, pin);
}

/// What one pin's reader and its rows may hold: the larger of its row bound, page and read size.
fn pin_allowance(pin: &Pin<'_>, budget: Option<&Arc<Budget>>) -> Result<usize, StoreError> {
    let (bounds, bytes) = pin.row_bounds(budget)?;
    Ok(bounds.maximum.max(bounds.page).max(bytes))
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
            let (bounds, bytes) = pin.row_bounds(budget)?;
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
        Self::new(inputs, None)
    }

    /// Merges `entry`'s `base` rows, if any, with its changes within `window` from the sources a
    /// chronological cursor selects at each block of `published`: kept changes files, segments
    /// and the held blocks. Returns the charge of the opened inputs.
    /// Each input borrows its identity from `published`, or keeps what `hold` gives a holder
    /// outliving it.
    pub(crate) fn entry(
        chain: &H256,
        entry: &Entry,
        base: Option<Parent<'pin>>,
        window: RangeInclusive<u32>,
        selection: &Selection<'_, 'pin>,
        budget: Option<&Arc<Budget>>,
    ) -> Result<(Self, shukuzo_core::memory::Charge), StoreError> {
        let Inputs { pins, indexed, held: held_input } =
            Self::sources(chain, entry, &window, selection, budget)?;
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
            + usize::from(held_input.is_some())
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
        Self::push_indexed(&mut inputs, sized_indexed, entry, selection.keys);
        inputs.extend(held_input);
        Ok((Self::new(inputs, selection.keys)?, charge))
    }

    /// The kept files, segments and held blocks holding `entry`'s changes within `window`, as the
    /// chronological cursor selects them at each block of `published`.
    fn sources(
        chain: &H256,
        entry: &Entry,
        window: &RangeInclusive<u32>,
        selection: &Selection<'_, 'pin>,
        budget: Option<&Arc<Budget>>,
    ) -> Result<Inputs<'pin>, StoreError> {
        let &Selection { committed, hold, keys } = selection;
        let published = &committed.published;
        let Entry::Main(_) = entry else {
            unreachable!("the caller merges only main storage entries");
        };
        let entry_kind = (Kind::Storage(file::Storage::Changes(entry.clone())), 0);
        let mut pins = Vec::new();
        let mut indexed = BTreeMap::new();
        let mut above: Option<RangeInclusive<u32>> = None;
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
                // reason: the generations hold consecutive blocks, whose writes are one input.
                crate::import::cursor::Source::Generation(_) => {
                    let first = match &above {
                        Some(covered) => *covered.start(),
                        None => *blocks.start(),
                    };
                    above = Some(first..=end);
                }
                crate::import::cursor::Source::Bodies | crate::import::cursor::Source::Missing => {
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
        let held = match above {
            Some(covered) => {
                let branch = committed.branch_at(*covered.end());
                let rows = Rows::Held(Box::new(Held::new(branch, entry, covered, keys, budget)?));
                Some(Input::new(rows, PayloadKind::Storage, Role::Change))
            }
            None => None,
        };
        Ok(Inputs { pins, indexed, held })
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
        keys: Option<&'pin Keys<'pin>>,
    ) {
        for (segments, covered, allowance) in sized_indexed {
            let at = segments
                .kept_keys(entry)
                .and_then(|index| index.keys().next())
                .map(|key| (key.clone(), 0, 0));
            inputs.push(Input::new(
                Rows::Indexed(Box::new(Indexed {
                    segments,
                    entry: entry.clone(),
                    window: covered,
                    allowance,
                    at,
                    keys,
                })),
                PayloadKind::Storage,
                Role::Change,
            ));
        }
    }

    /// Merges `inputs`, which deliver rows in one key order, from their first rows, reading of a
    /// file only the keys `keys` wants.
    fn new(inputs: Vec<Input<'pin>>, keys: Option<&'pin Keys<'pin>>) -> Result<Self, StoreError> {
        assert!(
            !inputs.array_windows::<2>().any(|[first, second]| first.kind != second.kind),
            "the inputs are built for one key order by their one caller"
        );
        let heads = BinaryHeap::with_capacity(inputs.len());
        let mut merge = Self { inputs, heads, pending: None, keys };
        for input in 0..merge.inputs.len() {
            merge.push(input)?;
        }
        Ok(merge)
    }

    fn push(&mut self, input: usize) -> Result<(), StoreError> {
        let keys = self.keys;
        let source = self.inputs.get_mut(input).expect("the input index is below the input count");
        loop {
            if let Some(row) = source.page.next() {
                if matches!(source.rows, Rows::File { rows: _, allowance: _ })
                    && !wanted(keys, row.key())?
                {
                    continue;
                }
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
                    Rows::Keys { rows: _, block: _, row: _ } | Rows::Held(_) | Rows::Indexed(_) => {
                        [0; 2]
                    }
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

    /// A range merge opens each segment once per pass, however many keys have a place in it:
    /// three one-block segments hold the same keys, so every key has a place in each. The
    /// region written from them reads back as the reference merge of the same segments.
    #[test]
    fn merging_opens_each_segment_once() {
        let mut opened = Vec::new();
        for keys in [64, 1024] {
            let directory = shukuzo_test_utils::directory::scratch();
            let store = crate::store::tests::open(
                directory.path(),
                &[shukuzo_test_support::spec::small_genesis()],
            );
            let pins = (32..=34)
                .map(|block| {
                    pinned(&store, block, block..=block, &rows(0..keys, block..=block, b"v"))
                })
                .collect::<Vec<_>>();
            let expected = merged(&pins);
            let Kind::Storage(file::Storage::Changes(entry)) = kind() else {
                unreachable!("storage segment")
            };
            let allowance = file::READ_BYTES;
            let mut index = crate::state::index::Index::of(32, 32);
            for (blocks, pin) in &pins {
                index.extend(&entry, blocks, &mut pin.raw(allowance).unwrap()).unwrap();
            }
            let hashes = pins.iter().map(|(_, pin)| pin.file().hash()).collect::<Vec<_>>();
            let segments = super::Segments {
                index: super::SegmentIndex::Kept(index),
                pins: pins.into_iter().map(|(blocks, pin)| (*blocks.start(), pin)).collect(),
            };
            let merging = || {
                raw::paged::Source::Merged(super::Merged {
                    segments: &segments,
                    entry: &entry,
                    from: 32,
                    allowance,
                    observe: None,
                })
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
            let counts = raw::tests::reads::Sink::new(hashes.len());
            counts.count();
            let packed = packed
                .train_keys(|sampling| {
                    sampling.region(
                        file::payload_kind(&kind()),
                        file::domain(&kind(), &range),
                        merging(),
                    )
                })
                .unwrap();
            let opens = hashes.iter().map(|hash| counts.of(*hash).opens).collect::<Vec<_>>();
            println!("merge keys={keys} segment_reader_opens={opens:?}");
            opened.push(opens);
            let (packed, facts) = packed
                .append(
                    file::packed::RegionKey::of(&kind(), &range),
                    file::domain(&kind(), &range),
                    file::packed::Arrays::Absent,
                    merging(),
                )
                .unwrap();
            let (_, _, finished) = packed.finish().unwrap();
            let mut written = raw::paged::rows::KeyRows::new(
                finished.reader(&facts.region).unwrap(),
                32..=63,
                None,
            );
            let mut actual = Vec::new();
            while let Some(page) =
                crate::tests::RowReader::next_page(&mut written, file::READ_BYTES).unwrap()
            {
                actual.extend(page);
            }
            assert_eq!(actual, expected);
        }
        assert_eq!(opened, [[1; 3], [1; 3]], "each segment's reader serves every key's place");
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
