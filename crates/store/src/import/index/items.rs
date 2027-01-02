//! The items of one member in one aligned group of blocks.

use std::borrow::Cow;
use std::collections::BTreeMap;

use parity_scale_codec::{Compact, Decode, Encode};
use shukuzo_core::merkle::Entry;
use shukuzo_kernel::blocks::{self, Presence};

use crate::import::index::identity::Occurrence;
use crate::import::index::{IndexRun, batch};
use crate::{StoreError, file};

/// One event or extrinsic an index posting names.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Decode, Encode)]
pub struct Posting {
    /// The block that holds it.
    pub block: u32,
    /// Its position in the block.
    pub index: u32,
    /// The pallet and variant indices of an event, zeros for an extrinsic.
    pub tags: [u8; 2],
    /// Whether the member has another occurrence in the block.
    pub continues: bool,
}

pub(crate) type Members = BTreeMap<Vec<u8>, Vec<u8>>;

fn bytes<'input>(input: &mut &'input [u8]) -> Result<&'input [u8], StoreError> {
    let length = Compact::<u32>::decode(input)?.0;
    let count = usize::try_from(length).ok().ok_or(StoreError::SizeOverflow)?;
    let (value, rest) = input.split_at_checked(count).ok_or(StoreError::MalformedRecord)?;
    *input = rest;
    Ok(value)
}

pub(crate) fn sources(run: &IndexRun) -> Vec<&Entry> {
    run.sources.keys().collect()
}

fn tag(sources: &[&Entry], entry: &Entry, presence: Presence) -> Result<u32, StoreError> {
    let slot = sources.binary_search(&entry).ok().ok_or(StoreError::RecordMismatch)?;
    let slot = u32::try_from(slot).ok().ok_or(StoreError::SizeOverflow)?;
    blocks::key_tag(slot, presence).ok_or(StoreError::SizeOverflow)
}

fn key(member: &[u8], source: u32, suffix: &[u8], output: &mut Vec<u8>) -> Result<(), StoreError> {
    Compact(source).encode_to(output);
    Compact(u32::try_from(suffix.len()).ok().ok_or(StoreError::SizeOverflow)?).encode_to(output);
    let found = if member.is_empty() {
        None
    } else {
        (0..suffix.len())
            .find(|start| suffix.get(*start..).is_some_and(|tail| tail.starts_with(member)))
    };
    if let Some(start) = found {
        Compact(u32::try_from(start + 1).ok().ok_or(StoreError::SizeOverflow)?).encode_to(output);
        output.extend_from_slice(suffix.get(..start).ok_or(StoreError::MalformedRecord)?);
        output.extend_from_slice(
            suffix.get(start + member.len()..).ok_or(StoreError::MalformedRecord)?,
        );
    } else {
        Compact(0_u32).encode_to(output);
        output.extend_from_slice(suffix);
    }
    Ok(())
}

pub(crate) struct Event<'value> {
    pub member: Cow<'value, [u8]>,
    pub tags: [u8; 2],
    pub position: u32,
}

#[derive(Default)]
pub(crate) struct Ordinals<K>(BTreeMap<K, (u32, Vec<u8>)>);

impl<K: AsRef<[u8]> + Ord> Ordinals<K> {
    pub(crate) fn push(
        &mut self,
        family: Occurrence,
        member: K,
        block: u32,
        position: u32,
        tags: &[u8],
    ) {
        let (last, items) = self.0.entry(member).or_insert((0, Vec::new()));
        if family == Occurrence::Calls && !items.is_empty() && position == *last {
            return;
        }
        items.push(batch::offset(block));
        items.extend_from_slice(tags);
        Compact(position - *last).encode_to(items);
        *last = position;
    }

    pub(crate) fn finish(self) -> Members {
        self.0.into_iter().map(|(member, (_, items))| (member.as_ref().encode(), items)).collect()
    }
}

impl<'value> Ordinals<Cow<'value, [u8]>> {
    pub(crate) fn event(&mut self, block: u32, event: Event<'value>) {
        self.push(Occurrence::Events, event.member, block, event.position, &event.tags);
    }
}

/// Key membership changes arrive in storage order.
pub(crate) fn pack(
    mut rows: Vec<file::Row>,
    before: &[&Entry],
    after: &[&Entry],
) -> Result<Members, StoreError> {
    rows.sort_unstable_by(|left, right| left.key().cmp(right.key()));
    let mut members = Members::new();
    for row in &rows {
        let mut input = row.key();
        let member = bytes(&mut input)?;
        let prefix =
            row.key().get(..row.key().len() - input.len()).ok_or(StoreError::MalformedRecord)?;
        let entry = Entry::decode(&mut input)?;
        let suffix = bytes(&mut input)?;
        let items = members.entry(Vec::from(prefix)).or_insert(Vec::new());
        items.push(batch::offset(row.block));
        let presence = if file::storage(row.payload())?.is_some() {
            Presence::Present
        } else {
            Presence::Absent
        };
        let state = blocks::source_block(row.block, presence).ok_or(StoreError::InvalidSource)?;
        let sources = if state == row.block { after } else { before };
        let tag = tag(sources, &entry, presence)?;
        key(member, tag, suffix, items)?;
    }
    Ok(members)
}

pub(crate) struct Cursor {
    /// The block of the item reached last.
    block: u32,
    row: file::Row,
    blocks: core::ops::RangeInclusive<u32>,
    family: Occurrence,
    at: usize,
    end: usize,
    earlier: Vec<usize>,
    /// Where the item reached last starts, past its block offset.
    item: usize,
    position: u32,
    more: bool,
}

pub(crate) struct Sources {
    pub blocks: core::ops::RangeInclusive<u32>,
    pub keys: Vec<Entry>,
    pub event: Option<Entry>,
    #[expect(dead_code, reason = "the reservation follows the resolved names until this run ends")]
    pub charge: shukuzo_core::memory::Charge,
}

enum Item<'input> {
    Key { presence: Presence, slot: usize, suffix: [&'input [u8]; KEY_PARTS] },
    Position { name: &'input [u8], delta: u32 },
}

fn item<'input>(
    family: Occurrence,
    mut key: &'input [u8],
    input: &mut &'input [u8],
) -> Result<Item<'input>, StoreError> {
    let name = match family {
        Occurrence::Keys => {
            let tag = Compact::<u32>::decode(input)?.0;
            let slot =
                usize::try_from(blocks::key_slot(tag)).ok().ok_or(StoreError::SizeOverflow)?;
            return Ok(Item::Key {
                presence: blocks::key_presence(tag),
                slot,
                suffix: decode_key(key, input)?,
            });
        }
        Occurrence::Events => {
            let (name, tail) = input.split_at_checked(2).ok_or(StoreError::MalformedRecord)?;
            *input = tail;
            name
        }
        Occurrence::EventNames => bytes(&mut key)?,
        Occurrence::Signers | Occurrence::Hashes | Occurrence::Calls => &[],
    };
    Ok(Item::Position { name, delta: Compact::<u32>::decode(input)?.0 })
}

impl Cursor {
    pub(crate) fn try_new(
        row: file::Row,
        blocks: core::ops::RangeInclusive<u32>,
        family: Occurrence,
        direction: crate::generation::Direction,
        charge: &mut shukuzo_core::memory::Charge,
    ) -> Result<Self, StoreError> {
        let value = file::storage(row.payload())?.ok_or(StoreError::InvalidTag)?;
        let end = value.bytes.len();
        let mut earlier = Vec::new();
        let mut at = 0;
        if direction == crate::generation::Direction::Reverse && blocks.start() != blocks.end() {
            // Deltas run forward within a block in either direction. Keep just the block starts.
            let mut input = value.bytes;
            let mut last = None;
            // Bound: each item consumes at least its block offset.
            while !input.is_empty() {
                let start = end - input.len();
                let offset = u8::decode(&mut input)?;
                let changed = last.is_some_and(|prior| prior != offset);
                if changed && earlier.len() == earlier.capacity() {
                    let count = usize::try_from(crate::limits::SEGMENT_BLOCKS)
                        .expect("the number of blocks in a segment fits in memory");
                    charge.reserve(&mut earlier, count)?;
                }
                if changed {
                    earlier.push(start);
                    at = start;
                }
                last = Some(offset);
                let _ = item(family, row.key(), &mut input)?;
            }
        }
        Ok(Self {
            block: row.block,
            row,
            blocks,
            family,
            at,
            end,
            earlier,
            item: at,
            position: 0,
            more: false,
        })
    }

    pub(crate) fn key(&self) -> &[u8] {
        self.row.key()
    }

    pub(crate) const fn continues(&self) -> bool {
        self.more
    }

    /// The blocks scanned whose items the row can hold.
    pub(crate) fn group(&self) -> core::ops::RangeInclusive<u32> {
        let (first, last) = (self.row.block, batch::last(self.row.block));
        first.max(*self.blocks.start())..=last.min(*self.blocks.end())
    }

    /// The event or extrinsic at the item reached.
    pub(crate) fn posting(&self) -> Result<Posting, StoreError> {
        let Item::Position { name, delta: _ } = self.reached()? else {
            return Err(StoreError::InvalidSource);
        };
        let tags = match *name {
            [] => [0, 0],
            [pallet, variant] => [pallet, variant],
            _ => return Err(StoreError::RecordMismatch),
        };
        Ok(Posting { block: self.block, index: self.position, tags, continues: self.more })
    }

    /// The canonical term of the item reached.
    pub(crate) fn row(
        &self,
        published: &crate::store::Committed,
        head: u32,
        logical: &Entry,
        names: &mut Option<Sources>,
        charge: &mut shukuzo_core::memory::Charge,
    ) -> Result<file::Row, StoreError> {
        let ordinal;
        let (presence, slot, suffix) = match self.reached()? {
            Item::Position { name, delta: _ } => {
                ordinal = Compact(self.position).encode();
                (Presence::Present, 0, [name, ordinal.as_slice(), &[]])
            }
            Item::Key { presence, slot, suffix } => (presence, slot, suffix),
        };
        let state =
            blocks::source_block(self.block, presence).ok_or(StoreError::MalformedRecord)?;
        let source = source(
            published,
            head,
            logical,
            ItemSource { family: self.family, state, slot },
            names,
            charge,
        )?;
        let length = suffix.iter().map(|part| part.len()).sum::<usize>();
        let len = Compact(u32::try_from(length).ok().ok_or(StoreError::SizeOverflow)?);
        let size = self.row.key().len()
            + source.encoded_size()
            + len.encoded_size()
            + length
            + file::raw::PRESENCE_BYTES;
        charge.grow(size + size_of::<file::Row>())?;
        let mut term = Vec::with_capacity(size);
        term.extend_from_slice(self.row.key());
        source.encode_to(&mut term);
        len.encode_to(&mut term);
        for part in suffix {
            term.extend_from_slice(part);
        }
        Ok(file::raw::presence(term, self.block, presence))
    }

    /// Steps to the next item in the scanned blocks and returns its block.
    pub(crate) fn step(&mut self) -> Result<Option<u32>, StoreError> {
        let value = file::storage(self.row.payload())?.ok_or(StoreError::InvalidTag)?;
        // Bound: each pass consumes an item or finishes the version.
        loop {
            if self.at == self.end {
                let Some(previous) = self.earlier.pop() else { return Ok(None) };
                self.end = previous;
                self.at = self.earlier.last().copied().unwrap_or(0);
            }
            let mut input =
                value.bytes.get(self.at..self.end).ok_or(StoreError::MalformedRecord)?;
            let offset = u8::decode(&mut input)?;
            let block = batch::block(self.row.block, offset)?;
            self.item = self.end - input.len();
            if let Item::Position { name: _, delta } =
                item(self.family, self.row.key(), &mut input)?
            {
                self.position = if self.block == block {
                    self.position.checked_add(delta).ok_or(StoreError::MalformedRecord)?
                } else {
                    delta
                };
            }
            self.block = block;
            self.at = self.end - input.len();
            self.more = input.first() == Some(&offset);
            if self.blocks.contains(&block) {
                return Ok(Some(block));
            }
        }
    }

    fn reached(&self) -> Result<Item<'_>, StoreError> {
        let value = file::storage(self.row.payload())?.ok_or(StoreError::InvalidTag)?;
        let mut input = value.bytes.get(self.item..).ok_or(StoreError::MalformedRecord)?;
        item(self.family, self.row.key(), &mut input)
    }
}

/// The stored prefix, the referenced member and the stored tail.
const KEY_PARTS: usize = 3;

fn decode_key<'row>(
    mut key: &'row [u8],
    input: &mut &'row [u8],
) -> Result<[&'row [u8]; KEY_PARTS], StoreError> {
    let size = Compact::<u32>::decode(input)?.0;
    let reference = Compact::<u32>::decode(input)?.0;
    let size = usize::try_from(size).ok().ok_or(StoreError::SizeOverflow)?;
    let member = if reference == 0 { &[][..] } else { bytes(&mut key)? };
    let stored = size.checked_sub(member.len()).ok_or(StoreError::MalformedRecord)?;
    let (rest, tail) = input.split_at_checked(stored).ok_or(StoreError::MalformedRecord)?;
    *input = tail;
    let start =
        usize::try_from(reference.saturating_sub(1)).ok().ok_or(StoreError::SizeOverflow)?;
    let (before, after) = rest.split_at_checked(start).ok_or(StoreError::MalformedRecord)?;
    Ok([before, member, after])
}

#[derive(Clone, Copy)]
struct ItemSource {
    family: Occurrence,
    state: u32,
    slot: usize,
}

fn source<'names>(
    published: &crate::store::Committed,
    head: u32,
    logical: &'names Entry,
    item: ItemSource,
    names: &'names mut Option<Sources>,
    charge: &shukuzo_core::memory::Charge,
) -> Result<&'names Entry, StoreError> {
    if matches!(item.family, Occurrence::Calls | Occurrence::Hashes | Occurrence::EventNames) {
        return Ok(logical);
    }
    if item.family == Occurrence::Signers {
        return Ok(&Entry::Extrinsics);
    }
    if names.as_ref().is_none_or(|current| !current.blocks.contains(&item.state)) {
        *names = Some(crate::import::index::prepare::lookup_items(
            published,
            head,
            logical,
            item.state,
            crate::import::charge(charge.budget(), 0)?,
        )?);
    }
    let selected = names.as_ref().ok_or(StoreError::RecordMismatch)?;
    if item.family == Occurrence::Events {
        selected.event.as_ref()
    } else {
        selected.keys.get(item.slot)
    }
    .ok_or(StoreError::RecordMismatch)
}

fn flush(
    member: &[u8],
    items: &[u8],
    point: u32,
    sink: &mut file::raw::paged::Sink<'_>,
) -> Result<(), StoreError> {
    let value = shukuzo_core::merkle::StorageBytes::inline(items);
    sink(file::raw::storage(member, point, Some(value), usize::MAX)?)
}

/// A sorted snapshot can spill. Only one member's items must fit in memory at a time.
pub(crate) fn snapshot(
    runs: &crate::import::index::Runs,
    run: &IndexRun,
    point: u32,
    sink: &mut file::raw::paged::Sink<'_>,
) -> Result<(), StoreError> {
    let sources = sources(run);
    let mut current = Vec::new();
    let mut items = Vec::new();
    for row in runs.indexed_rows()? {
        let row = row?;
        let mut input = row.key();
        let member = bytes(&mut input)?;
        let prefix =
            row.key().get(..row.key().len() - input.len()).ok_or(StoreError::MalformedRecord)?;
        if prefix != current {
            if !items.is_empty() {
                flush(&current, &items, point, sink)?;
                items.clear();
            }
            current.clear();
            current.extend_from_slice(prefix);
        }
        let entry = Entry::decode(&mut input)?;
        let suffix = bytes(&mut input)?;
        let tag = tag(&sources, &entry, Presence::Present)?;
        items.push(batch::offset(point));
        key(member, tag, suffix, &mut items)?;
    }
    if !items.is_empty() {
        flush(&current, &items, point, sink)?;
    }
    Ok(())
}
