//! Batch deliveries from stateless node-side cursor positions.

use core::num::{NonZeroU32, NonZeroUsize};
use std::collections::BTreeSet;
use std::sync::Arc;

use parity_scale_codec::{Decode, Encode};
use parking_lot::Mutex;
use shukuzo_core::memory::{Budget, Charge};
use shukuzo_core::merkle::{Entry, StorageBytes};
use shukuzo_store::finality::Finalized;
use shukuzo_store::import::{self, Direction, Occurrence, Requested, Strings};
use shukuzo_store::{ReadView, StoreError, file};

use crate::block::set::BlockSet;
use crate::boundary::{
    Answer, BlockHeaders, Blocks, Count, EventFilter, Failure, Handle, NextOrdinals, NextPostings,
    Reads, Wanted,
};

pub(crate) fn size(rows: NonZeroU32) -> NonZeroUsize {
    NonZeroUsize::try_from(rows).expect("all block counts fit usize")
}

/// The writes of one delivery, in columns.
#[derive(Debug, Default, Decode, Encode)]
pub struct Versions {
    keys: Strings,
    blocks: Vec<u32>,
    /// Whether each write's value is hashed; none for a deletion.
    hashed: Vec<Option<bool>>,
    /// The written values, empty for a deletion.
    values: Strings,
}

impl Versions {
    /// The writes in the order they were read.
    pub(crate) fn iter(&self) -> impl Iterator<Item = file::Version<'_>> {
        (0..self.len()).map(|index| self.get(index).expect("each column has every write"))
    }

    /// Adds `row`; `charge` holds what the columns reserve.
    fn push(&mut self, row: &file::Version<'_>, charge: &mut Charge) -> Result<(), StoreError> {
        let file::Version { key, block, value } = row;
        let hashed = value.as_ref().map(|value| value.hashed);
        let value = value.as_ref().map(|value| value.bytes).unwrap_or(&[]);
        self.keys.push(key, charge)?;
        charge.extend(&mut self.blocks, &[*block])?;
        charge.extend(&mut self.hashed, &[hashed])?;
        self.values.push(value, charge)
    }

    fn get(&self, index: usize) -> Option<file::Version<'_>> {
        let (key, bytes) = (self.keys.get(index)?, self.values.get(index)?);
        let value = self.hashed.get(index)?.map(|hashed| StorageBytes { hashed, bytes });
        Some(file::Version { key, block: *self.blocks.get(index)?, value })
    }

    const fn len(&self) -> usize {
        self.blocks.len()
    }

    /// The bytes of the keys and values.
    const fn bytes(&self) -> usize {
        self.keys.bytes() + self.values.bytes()
    }
}

/// What a scan answers one request.
#[derive(Debug, Default, Decode, Encode)]
pub struct Delivery {
    /// The writes read; none for a scan that only counts them.
    pub versions: Versions,
    /// How many stored rows were read.
    pub read: u64,
    /// What each file read cost.
    pub reads: Reads,
    /// The node's scan while it has blocks left to read.
    pub rest: Option<Handle>,
}

/// What a read of `entry` in `blocks` asks the store for.
pub(crate) fn requested(entry: &Entry, blocks: Blocks) -> Requested {
    Requested { entries: BTreeSet::from([entry.clone()]), blocks }
}

/// Stateless chronological scan position holding no open file cursor or pinned view between pages.
pub(crate) struct Scan {
    storage: file::Storage,
    /// The blocks still to read; `position` is in the first range of them.
    blocks: BlockSet,
    direction: Direction,
    /// None where the scan reads every key of its entry.
    prefixes: Option<Arc<[Vec<u8>]>>,
    wanted: Wanted,
    position: Option<import::cursor::Position>,
    /// Holds the bytes of the position.
    retained: Charge,
}

impl Scan {
    pub(crate) fn new(
        storage: file::Storage,
        blocks: BlockSet,
        direction: Direction,
        prefixes: Vec<Vec<u8>>,
        wanted: Wanted,
        retained: Charge,
    ) -> Self {
        let (file::Storage::Changes(entry) | file::Storage::Snapshot(entry)) = &storage;
        let whole = prefixes.iter().any(|prefix| prefix == entry.prefix());
        let prefixes = if whole { None } else { Some(Arc::from(prefixes)) };
        Self { storage, blocks, direction, prefixes, wanted, position: None, retained }
    }

    /// Whether no block is left to read.
    pub(crate) fn ended(&self) -> bool {
        self.blocks.is_empty()
    }

    /// What the blocks still to read ask the store for.
    pub(crate) fn input(&self) -> Requested {
        let (file::Storage::Changes(entry) | file::Storage::Snapshot(entry)) = &self.storage;
        requested(entry, self.blocks.hull())
    }

    /// Reads one range after the other while the request has room for more rows.
    pub(crate) fn visit(
        &mut self,
        history: &import::History,
        budget: &Arc<Budget>,
        limit: NonZeroU32,
        charge: &mut Charge,
    ) -> Result<Delivery, Failure> {
        let mut delivery = Delivery::default();
        // Bound: each pass but the last ends one of the finite ranges.
        while self.room(&delivery, limit).is_some() {
            let Some((range, mut cursor)) = self.open(history)? else { break };
            self.read(&range, &mut cursor, limit, budget, charge, &mut delivery)?;
            charge.extend(&mut delivery.reads, cursor.counters())?;
            let next = cursor.into_position();
            self.retained.resize(next.bytes())?;
            if !next.is_done() {
                self.position = Some(next);
                break;
            }
            let _ = self.blocks.take(usize::MAX, &range, self.direction);
            self.position = None;
        }
        Ok(delivery)
    }

    /// The cursor over the next range, or `None` past the last one.
    fn open(
        &self,
        history: &import::History,
    ) -> Result<Option<(Blocks, import::cursor::Rows)>, Failure> {
        let Some(range) = self.blocks.first_range(self.direction) else { return Ok(None) };
        let mut cursor = history.scan(&file::Kind::Storage(self.storage.clone()), range.clone())?;
        cursor.select_reverse(self.direction)?;
        if let Some(prefixes) = &self.prefixes {
            cursor.restrict_prefixes(Arc::clone(prefixes))?;
        }
        if let Some(position) = self.position.clone() {
            cursor.resume(position)?;
        }
        Ok(Some((range, cursor)))
    }

    /// How many of the `limit` rows a request asks for `delivery` still takes.
    fn room(&self, delivery: &Delivery, limit: NonZeroU32) -> Option<NonZeroUsize> {
        let taken = match self.wanted {
            Wanted::Count => usize::try_from(delivery.read).expect("a row count fits memory"),
            Wanted::Rows => delivery.versions.len(),
        };
        let left = NonZeroUsize::new(size(limit).get().saturating_sub(taken));
        left.filter(|_| delivery.versions.bytes() < crate::table::BATCH_BYTES)
    }

    /// Reads rows of `range` into `delivery` while it has room, and once in the last range.
    fn read(
        &self,
        range: &Blocks,
        cursor: &mut import::cursor::Rows,
        limit: NonZeroU32,
        budget: &Arc<Budget>,
        charge: &mut Charge,
        delivery: &mut Delivery,
    ) -> Result<(), Failure> {
        let last = self.blocks.hull() == *range;
        let pass = Mutex::new(budget.charge(0)?);
        let mut output = budget.charge(0)?;
        // Bound: each pass takes rows of the finite range.
        while let Some(room) = self.room(delivery, limit) {
            let more = match self.wanted {
                Wanted::Count => {
                    let count = cursor.count_storage(
                        charge,
                        &|bytes| Ok(pass.lock().resize(bytes)?),
                        Some(&|| budget.active()),
                        room,
                    )?;
                    delivery.read += rows_read(count.unwrap_or(0));
                    count.is_some()
                }
                Wanted::Rows => cursor.visit(
                    charge,
                    &|bytes| Ok(pass.lock().resize(bytes)?),
                    Some(&|| budget.active()),
                    room,
                    &mut |rows, count| {
                        delivery.read += rows_read(count);
                        for row in rows {
                            delivery.versions.push(&row?, &mut output)?;
                        }
                        Ok(())
                    },
                )?,
            };
            if last || !more {
                break;
            }
        }
        charge.absorb(output);
        Ok(())
    }
}

fn rows_read(count: usize) -> u64 {
    u64::try_from(count).expect("a row count fits u64")
}

#[derive(Clone, Copy)]
struct AfterPosting {
    block: u32,
    index: u32,
    continues: bool,
}

enum SeekResume {
    None,
    Position(import::CandidatePosition),
    After(AfterPosting),
}

struct PostingSeek {
    prefixes: Vec<Vec<u8>>,
    direction: Direction,
    filter: Option<EventFilter>,
    /// The blocks still to read; `resume` is in the first range of them.
    blocks: BlockSet,
    resume: SeekResume,
    request: usize,
    /// Holds the `request` bytes of this seek and those of its position.
    charge: Charge,
}

/// Stateless lookup postings position holding no open index or pinned view between pages.
pub(crate) struct Postings {
    entry: Entry,
    occurrence: Occurrence,
    blocks: BlockSet,
    direction: Direction,
    seek: Option<PostingSeek>,
}

impl Postings {
    pub(crate) const fn new(
        entry: Entry,
        occurrence: Occurrence,
        blocks: BlockSet,
        direction: Direction,
    ) -> Self {
        Self { entry, occurrence, blocks, direction, seek: None }
    }

    pub(crate) fn open(
        &self,
        view: &ReadView,
        head: &Finalized,
        direction: Direction,
        budget: &Arc<Budget>,
    ) -> Result<import::Index, Failure> {
        let (index, _) = view.prepare_lookup(
            head,
            self.entry.clone(),
            self.occurrence,
            self.blocks.hull(),
            direction,
            budget,
        )?;
        Ok(index)
    }

    pub(crate) fn declarations(
        &self,
        view: &ReadView,
        head: &Finalized,
        budget: &Arc<Budget>,
        block: u32,
        charge: &mut Charge,
    ) -> Result<import::LookupDeclarations, Failure> {
        Ok(self.open(view, head, self.direction, budget)?.declarations(block, charge)?)
    }

    pub(crate) fn source_names(
        &self,
        view: &ReadView,
        head: &Finalized,
        budget: &Arc<Budget>,
        block: u32,
        charge: &mut Charge,
    ) -> Result<(Blocks, Arc<shukuzo_store::code::declared::Definition>), Failure> {
        Ok(self.open(view, head, self.direction, budget)?.source_names(block, charge)?)
    }

    pub(crate) fn seek(
        &mut self,
        prefixes: Vec<Vec<u8>>,
        direction: Direction,
        filter: Option<EventFilter>,
        budget: &Arc<Budget>,
    ) -> Result<(), Failure> {
        if prefixes.is_empty() {
            return Err(Failure::Malformed);
        }
        if let Some(filter) = &filter {
            if prefixes.len() != 1 || self.occurrence != Occurrence::Events {
                return Err(Failure::Malformed);
            }
            if !valid_filter(filter) {
                return Err(Failure::Malformed);
            }
        }
        let prefix_bytes: usize =
            prefixes.iter().map(|prefix| size_of::<Vec<u8>>() + prefix.capacity()).sum();
        let filter_bytes = filter.as_ref().map(Encode::encoded_size).unwrap_or(0);
        let request = prefix_bytes + filter_bytes + self.blocks.encoded_size();
        let charge = budget.charge(request)?;
        self.seek = Some(PostingSeek {
            prefixes,
            direction,
            filter,
            blocks: self.blocks.clone(),
            resume: SeekResume::None,
            request,
            charge,
        });
        Ok(())
    }

    pub(crate) fn next(
        &mut self,
        view: &ReadView,
        head: &Finalized,
        budget: &Arc<Budget>,
        limit: NonZeroU32,
        charge: &mut Charge,
    ) -> Answer<NextPostings> {
        let mut rows = Vec::new();
        let mut bytes: usize = 0;
        let read = self.page(view, head, budget, charge, |cursor, index, _range, charge| {
            // Bound: each pass adds a row to the request or ends the range.
            while rows.len() < size(limit).get() && bytes < crate::table::BATCH_BYTES {
                let Some(found) = cursor.advance(index, charge) else { return Ok((true, 0)) };
                let (row, held) = found?;
                let continues = cursor.continues();
                bytes = bytes.saturating_add(held.bytes());
                charge.absorb(held);
                charge.reserve(&mut rows, 1)?;
                rows.push((row, continues));
            }
            Ok((false, 0))
        })?;
        Ok((rows, read))
    }

    pub(crate) fn ordinals(
        &mut self,
        view: &ReadView,
        head: &Finalized,
        budget: &Arc<Budget>,
        limit: NonZeroU32,
        charge: &mut Charge,
    ) -> Answer<NextOrdinals> {
        let mut rows = Vec::new();
        let read = self.visit_postings(
            view,
            head,
            budget,
            size(limit).get(),
            charge,
            |posting, charge| {
                charge.extend(&mut rows, &[posting])?;
                Ok(())
            },
        )?;
        Ok((rows, read))
    }

    /// How many postings are left, up to `limit`.
    pub(crate) fn count(
        &mut self,
        view: &ReadView,
        head: &Finalized,
        budget: &Arc<Budget>,
        limit: NonZeroU32,
        charge: &mut Charge,
    ) -> Answer<Count> {
        let mut count: u32 = 0;
        let read = self.visit_postings(
            view,
            head,
            budget,
            size(limit).get(),
            charge,
            |_posting, _charge| {
                count += 1;
                Ok(())
            },
        )?;
        Ok((count, read))
    }

    fn visit_postings<F: FnMut(import::Posting, &mut Charge) -> Result<(), Failure>>(
        &mut self,
        view: &ReadView,
        head: &Finalized,
        budget: &Arc<Budget>,
        limit: usize,
        charge: &mut Charge,
        mut emit: F,
    ) -> Result<u64, Failure> {
        let Some(current) = &self.seek else { return Err(Failure::InvalidHandle) };
        if current.blocks.is_empty() {
            return Ok(0);
        }
        if let Some(filter) = current.filter.clone() {
            let direction = current.direction;
            let mut emitted = 0;
            return self.page(view, head, budget, charge, |cursor, index, range, charge| {
                filtered_range(
                    view,
                    head,
                    budget,
                    cursor,
                    index,
                    range,
                    &filter,
                    direction,
                    limit,
                    &mut emitted,
                    charge,
                    &mut emit,
                )
            });
        }
        if current.prefixes.len() > 1 {
            return self.visit_merged(view, head, budget, limit, charge, emit);
        }
        let mut emitted = 0;
        self.page(view, head, budget, charge, |cursor, index, _range, charge| {
            // Bound: each pass emits one posting or ends the range.
            while emitted < limit {
                let Some(posting) = cursor.posting(index, charge) else { return Ok((true, 0)) };
                emit(posting?, charge)?;
                emitted += 1;
            }
            Ok((false, 0))
        })
    }

    fn visit_merged<F: FnMut(import::Posting, &mut Charge) -> Result<(), Failure>>(
        &mut self,
        view: &ReadView,
        head: &Finalized,
        budget: &Arc<Budget>,
        limit: usize,
        charge: &mut Charge,
        mut emit: F,
    ) -> Result<u64, Failure> {
        let Some(current) = &self.seek else { return Err(Failure::InvalidHandle) };
        let direction = current.direction;
        let index = self.open(view, head, direction, budget)?;
        let seek = self.seek.as_mut().expect("the cursor has a seek position");
        let mut emitted = 0;
        let mut bytes_read = 0;
        // Bound: each pass finishes one range of `seek.blocks` or reaches `limit`.
        while let Some(range) = seek.blocks.first_range(direction) {
            let after = match seek.resume {
                SeekResume::After(after) => Some(after),
                SeekResume::None => None,
                SeekResume::Position(_) => return Err(Failure::InvalidHandle),
            };
            let (window, skip_in_block) = resume_window(&range, after, direction);
            let Some(window) = window else {
                let _ = seek.blocks.take(usize::MAX, &range, direction);
                seek.resume = SeekResume::None;
                continue;
            };
            let (ended, last, range_bytes) = merged_range(
                &index,
                &seek.prefixes,
                &window,
                skip_in_block,
                direction,
                limit,
                &mut emitted,
                after,
                charge,
                &mut emit,
            )?;
            bytes_read += range_bytes;
            if ended {
                let _ = seek.blocks.take(usize::MAX, &range, direction);
                seek.resume = SeekResume::None;
                continue;
            }
            seek.resume = match last {
                Some(next) => SeekResume::After(next),
                None => SeekResume::None,
            };
            break;
        }
        Ok(bytes_read)
    }

    /// Calls `read` with a cursor over one range after the other, while it answers that it read
    /// the range to its end. Answers the bytes read.
    fn page<
        F: FnMut(
            &mut import::Candidates,
            &import::Index,
            &Blocks,
            &mut Charge,
        ) -> Result<(bool, u64), Failure>,
    >(
        &mut self,
        view: &ReadView,
        head: &Finalized,
        budget: &Arc<Budget>,
        charge: &mut Charge,
        mut read: F,
    ) -> Result<u64, Failure> {
        let Some(current) = &self.seek else { return Err(Failure::InvalidHandle) };
        let mut bytes_read = 0;
        if current.blocks.is_empty() {
            return Ok(bytes_read);
        }
        let index = self.open(view, head, current.direction, budget)?;
        let seek = self.seek.as_mut().expect("the cursor has a seek position");
        let [prefix] = seek.prefixes.as_slice() else { return Err(Failure::Malformed) };
        // Bound: each pass but the last ends one of the finite ranges.
        while let Some(range) = seek.blocks.first_range(seek.direction) {
            let mut cursor =
                index.cursor_in(range.clone(), prefix, seek.direction, usize::MAX, charge)?;
            match &seek.resume {
                SeekResume::Position(position) => cursor.resume(position.clone())?,
                SeekResume::None => {}
                SeekResume::After(_) => return Err(Failure::InvalidHandle),
            }
            let (ended, extra_bytes) = read(&mut cursor, &index, &range, charge)?;
            bytes_read += cursor.read_bytes() + extra_bytes;
            if ended {
                let _ = seek.blocks.take(usize::MAX, &range, seek.direction);
                seek.resume = SeekResume::None;
                continue;
            }
            let next = cursor.into_position();
            seek.charge.resize(seek.request + next.bytes())?;
            seek.resume = SeekResume::Position(next);
            break;
        }
        Ok(bytes_read)
    }
}

fn resume_window(
    range: &Blocks,
    after: Option<AfterPosting>,
    direction: Direction,
) -> (Option<Blocks>, Option<(u32, u32)>) {
    match after {
        None => (Some(range.clone()), None),
        Some(AfterPosting { block, index: ordinal, continues: true }) => {
            let window = match direction {
                Direction::Forward => block..=*range.end(),
                Direction::Reverse => *range.start()..=block,
            };
            (Some(window), Some((block, ordinal)))
        }
        Some(AfterPosting { block, index: _, continues: false }) => {
            let window = match direction {
                Direction::Forward => block
                    .checked_add(1)
                    .filter(|next| next <= range.end())
                    .map(|next| next..=*range.end()),
                Direction::Reverse => block
                    .checked_sub(1)
                    .filter(|previous| previous >= range.start())
                    .map(|previous| *range.start()..=previous),
            };
            (window, None)
        }
    }
}

#[expect(
    clippy::too_many_arguments,
    reason = "multi-prefix merge streams across open cursors, resume state, direction and sink"
)]
fn merged_range<F: FnMut(import::Posting, &mut Charge) -> Result<(), Failure>>(
    index: &import::Index,
    prefixes: &[Vec<u8>],
    window: &Blocks,
    skip_in_block: Option<(u32, u32)>,
    direction: Direction,
    limit: usize,
    emitted: &mut usize,
    initial_last: Option<AfterPosting>,
    charge: &mut Charge,
    emit: &mut F,
) -> Result<(bool, Option<AfterPosting>, u64), Failure> {
    let mut cursors = Vec::with_capacity(prefixes.len());
    let mut slots = Vec::with_capacity(prefixes.len());
    for prefix in prefixes {
        let mut cursor = index.cursor_in(window.clone(), prefix, direction, usize::MAX, charge)?;
        let first = next_after(&mut cursor, index, skip_in_block, charge)?;
        cursors.push(cursor);
        slots.push(first);
    }
    let mut last = initial_last;
    let mut ended = true;
    // Bound: each iteration pops at least one posting from a finite cursor until `limit`.
    while *emitted < limit {
        let Some(mut chosen) = earliest_posting(&slots, direction) else { break };
        advance_matching(&mut cursors, &mut slots, index, chosen, charge)?;
        chosen.continues = slots.iter().flatten().any(|posting| posting.block == chosen.block);
        last = Some(AfterPosting {
            block: chosen.block,
            index: chosen.index,
            continues: chosen.continues,
        });
        emit(chosen, charge)?;
        *emitted += 1;
        if *emitted >= limit {
            ended = false;
            break;
        }
    }
    let mut range_bytes = 0;
    for cursor in &cursors {
        range_bytes += cursor.read_bytes();
    }
    Ok((ended, last, range_bytes))
}

fn earliest_posting(
    slots: &[Option<import::Posting>],
    direction: Direction,
) -> Option<import::Posting> {
    let mut best: Option<import::Posting> = None;
    for &candidate in slots.iter().flatten() {
        let earlier = best.is_none_or(|found| posting_order(candidate, found, direction).is_lt());
        if earlier {
            best = Some(candidate);
        }
    }
    best
}

fn advance_matching(
    cursors: &mut [import::Candidates],
    slots: &mut [Option<import::Posting>],
    index: &import::Index,
    chosen: import::Posting,
    charge: &Charge,
) -> Result<(), Failure> {
    // reason: `cursors` and `slots` hold one entry per prefix.
    for (cursor, slot) in cursors.iter_mut().zip(slots) {
        if slot
            .is_some_and(|posting| posting.block == chosen.block && posting.index == chosen.index)
        {
            *slot = cursor.posting(index, charge).transpose()?;
        }
    }
    Ok(())
}

#[expect(
    clippy::too_many_arguments,
    reason = "filtered event range coordinates view, member cursor, EventFilter, direction and sink"
)]
fn filtered_range<F: FnMut(import::Posting, &mut Charge) -> Result<(), Failure>>(
    view: &ReadView,
    head: &Finalized,
    budget: &Arc<Budget>,
    member: &mut import::Candidates,
    index: &import::Index,
    range: &Blocks,
    filter: &EventFilter,
    direction: Direction,
    limit: usize,
    emitted: &mut usize,
    charge: &mut Charge,
    emit: &mut F,
) -> Result<(bool, u64), Failure> {
    match filter {
        EventFilter::Broad { pallets, arms } => {
            let ended = member_filtered(
                member,
                index,
                limit,
                emitted,
                charge,
                |posting| {
                    pallets.binary_search(&posting.tags[0]).is_ok()
                        || arms.binary_search(&posting.tags).is_ok()
                },
                emit,
            )?;
            Ok((ended, 0))
        }
        EventFilter::Intersect { event_entry, tags } => {
            let names_index = match view.prepare_lookup(
                head,
                event_entry.clone(),
                Occurrence::EventNames,
                range.clone(),
                direction,
                budget,
            ) {
                Ok((names, None)) if names.blocks() == *range => Some(names),
                Ok(_)
                | Err(
                    StoreError::UnknownIndex { block: _ }
                    | StoreError::MissingIndexRows { index: _, block: _ },
                ) => None,
                Err(error) => return Err(Failure::from(error)),
            };
            if let Some(names_index) = names_index {
                leapfrog_range(
                    member,
                    index,
                    &names_index,
                    range,
                    tags,
                    direction,
                    limit,
                    emitted,
                    charge,
                    emit,
                )
            } else {
                let ended = member_filtered(
                    member,
                    index,
                    limit,
                    emitted,
                    charge,
                    |posting| tags.binary_search(&posting.tags).is_ok(),
                    emit,
                )?;
                Ok((ended, 0))
            }
        }
    }
}

fn valid_filter(filter: &EventFilter) -> bool {
    match filter {
        EventFilter::Intersect { event_entry: _, tags } => {
            !tags.is_empty() && tags.array_windows().all(|[left, right]| left < right)
        }
        EventFilter::Broad { pallets, arms } => {
            let non_empty = !pallets.is_empty() || !arms.is_empty();
            let pallets_sorted = pallets.array_windows().all(|[left, right]| left < right);
            let arms_sorted = arms.array_windows().all(|[left, right]| left < right);
            non_empty && pallets_sorted && arms_sorted
        }
    }
}

fn posting_order(
    left: import::Posting,
    right: import::Posting,
    direction: Direction,
) -> core::cmp::Ordering {
    let block = match direction {
        Direction::Forward => left.block.cmp(&right.block),
        Direction::Reverse => right.block.cmp(&left.block),
    };
    block.then_with(|| left.index.cmp(&right.index))
}

fn next_after(
    cursor: &mut import::Candidates,
    index: &import::Index,
    skip_in_block: Option<(u32, u32)>,
    charge: &Charge,
) -> Result<Option<import::Posting>, Failure> {
    // Bound: consumes postings from the finite cursor until past `skip_in_block` or exhausted.
    while let Some(posting) = cursor.posting(index, charge) {
        let posting = posting?;
        if let Some((block, ordinal)) = skip_in_block
            && posting.block == block
            && posting.index <= ordinal
        {
            continue;
        }
        return Ok(Some(posting));
    }
    Ok(None)
}

fn member_filtered<
    P: Fn(&import::Posting) -> bool,
    E: FnMut(import::Posting, &mut Charge) -> Result<(), Failure>,
>(
    member: &mut import::Candidates,
    index: &import::Index,
    limit: usize,
    emitted: &mut usize,
    charge: &mut Charge,
    matches: P,
    emit: &mut E,
) -> Result<bool, Failure> {
    // Bound: consumes postings from the finite cursor until `limit` is reached or exhausted.
    while *emitted < limit {
        let Some(posting) = member.posting(index, charge) else { return Ok(true) };
        let posting = posting?;
        if matches(&posting) {
            emit(posting, charge)?;
            *emitted += 1;
        }
    }
    Ok(false)
}

fn edge(range: &Blocks, direction: Direction) -> u32 {
    match direction {
        Direction::Forward => *range.start(),
        Direction::Reverse => *range.end(),
    }
}

#[expect(
    clippy::too_many_arguments,
    reason = "symmetric leapfrog coordinates member and EventNames indexes, tags, direction and sink"
)]
fn leapfrog_range<E: FnMut(import::Posting, &mut Charge) -> Result<(), Failure>>(
    member: &mut import::Candidates,
    index: &import::Index,
    names_index: &import::Index,
    range: &Blocks,
    tags: &[[u8; 2]],
    direction: Direction,
    limit: usize,
    emitted: &mut usize,
    charge: &mut Charge,
    emit: &mut E,
) -> Result<(bool, u64), Failure> {
    let mut tag_cursors = Vec::with_capacity(tags.len());
    for tag in tags {
        let prefix = tag.as_slice().encode();
        tag_cursors.push(names_index.cursor_in(
            range.clone(),
            &prefix,
            direction,
            usize::MAX,
            charge,
        )?);
    }
    let mut tag_groups: Vec<Option<Blocks>> = vec![None; tag_cursors.len()];
    let mut tag_done: Vec<bool> = vec![false; tag_cursors.len()];
    let mut ended = true;
    let first_tag = union_seek(
        &mut tag_cursors,
        &mut tag_groups,
        &mut tag_done,
        names_index,
        edge(range, direction),
        direction,
        charge,
    )?;
    let mut member_group = match first_tag {
        Some(tag) => member.seek_group(index, edge(&tag, direction), charge)?,
        None => None,
    };
    // Bound: each pass either drains a finite group or leaps `member` strictly past it.
    while let Some(mg) = member_group {
        let Some(tg) = union_seek(
            &mut tag_cursors,
            &mut tag_groups,
            &mut tag_done,
            names_index,
            edge(&mg, direction),
            direction,
            charge,
        )?
        else {
            break;
        };
        if *mg.start() <= *tg.end() && *tg.start() <= *mg.end() {
            if !drain_matching_group(member, index, tags, limit, emitted, charge, emit)? {
                ended = false;
                break;
            }
            member_group = member.peek_group(index, charge)?;
        } else {
            member_group = member.seek_group(index, edge(&tg, direction), charge)?;
        }
    }
    let mut extra_bytes = 0;
    for cursor in &tag_cursors {
        extra_bytes += cursor.read_bytes();
    }
    Ok((ended, extra_bytes))
}

/// Drains postings in `member`'s active group, returning `false` if `limit` was reached.
fn drain_matching_group<E: FnMut(import::Posting, &mut Charge) -> Result<(), Failure>>(
    member: &mut import::Candidates,
    index: &import::Index,
    tags: &[[u8; 2]],
    limit: usize,
    emitted: &mut usize,
    charge: &mut Charge,
    emit: &mut E,
) -> Result<bool, Failure> {
    // Bound: drains the finite postings of one 32-block group until exhausted or `limit`.
    while let Some(posting) = member.next_posting_in_group(index, charge)? {
        if tags.binary_search(&posting.tags).is_ok() {
            emit(posting, charge)?;
            *emitted += 1;
            if *emitted >= limit {
                return Ok(false);
            }
        }
    }
    Ok(true)
}

/// Seeks every non-exhausted tag cursor to reach or pass `target` without reading value pages,
/// returning the earliest resulting group in `direction` across all tags.
fn union_seek(
    cursors: &mut [import::Candidates],
    groups: &mut [Option<Blocks>],
    done: &mut [bool],
    names_index: &import::Index,
    target: u32,
    direction: Direction,
    charge: &Charge,
) -> Result<Option<Blocks>, Failure> {
    let mut best: Option<Blocks> = None;
    // reason: `cursors`, `groups` and `done` all have one entry per tag.
    for ((cursor, slot), finished) in cursors.iter_mut().zip(groups).zip(done) {
        if *finished {
            continue;
        }
        let needs_seek = match slot.as_ref() {
            None => true,
            Some(group) => match direction {
                Direction::Forward => *group.end() < target,
                Direction::Reverse => *group.start() > target,
            },
        };
        if needs_seek {
            *slot = cursor.seek_group(names_index, target, charge)?;
            if slot.is_none() {
                *finished = true;
                continue;
            }
        }
        let Some(group) = slot.as_ref() else { continue };
        let replace = match (&best, direction) {
            (None, _) => true,
            (Some(current), Direction::Forward) => {
                group.start() < current.start()
                    || (group.start() == current.start() && group.end() > current.end())
            }
            (Some(current), Direction::Reverse) => {
                group.end() > current.end()
                    || (group.end() == current.end() && group.start() < current.start())
            }
        };
        if replace {
            best = Some(group.clone());
        }
    }
    Ok(best)
}

pub(crate) fn headers(
    source: &import::Blocks,
    ranges: Vec<Blocks>,
    direction: Direction,
    charge: &mut Charge,
) -> Answer<BlockHeaders> {
    let mut encoded = Vec::new();
    let mut reads = file::Reads::default();
    let mut position = 0;
    for range in ranges {
        for step in source.headers(range, direction, import::HeaderProof::Omit, Some(&mut reads)) {
            import::check_batch(charge, position)?;
            position += 1;
            let (row, _held) = step?;
            charge.reserve(&mut encoded, 1)?;
            charge.grow(row.encoded.capacity())?;
            encoded.push(row.encoded);
        }
    }
    Ok((encoded, (reads.requested_bytes, reads.unit_decodes, reads.logical_decodes)))
}
