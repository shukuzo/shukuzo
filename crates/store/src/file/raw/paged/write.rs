//! The paged writer: one region's entries in key order, paginated into whole Keys entries and
//! compressed as it paginates with the file's Keys dictionary, trained beforehand by [`Sample`]
//! over the file's regions. A region's source is its rows, or a file range's kept segments
//! merged key by key. In a segment region, a key's versions in the segment that are all present,
//! share a tag and a length and number at least [`ARRAY_VERSIONS`] form an array when it fits
//! [`ARRAY`]; array pages are staged in a scratch file and follow the `PageIndex`. A range region
//! names its kept segments' arrays and copies their array pages after its `PageIndex`.

use crate::StoreError;
use core::mem;
use std::collections::BTreeMap;
use std::io::{Read as _, Seek as _, Write};
use std::os::unix::fs::FileExt as _;

use crate::file::Domain;
use crate::file::raw::paged::{
    ARRAY, ARRAY_INDEX, ARRAY_PAGE, ARRAY_ROW, ARRAY_VERSIONS, ARRAYS, ArrayIndex, ArrayPageRow,
    Counts, DICTIONARY, DICTIONARY_FROM, Descriptor, INDEX, Maxima, PAGE, PAGES, PageIndex,
    PageRow, Pages, Part, SAMPLE, SAMPLES_PER_BYTE, SEGMENT, segments, stored, wide, widen,
};
use crate::file::raw::{
    Encoder, PayloadKind, Row, checksum, compact, compact_len, exact, extend, length, reserve,
    spare,
};

/// One Keys page as the paginator emits it.
struct Emitted<'page> {
    part: Part,
    /// Whether every entry on the page has arrays, so the page is stored as its bytes.
    raw: bool,
    bytes: &'page [u8],
    blocks: (u32, u32),
    fence: Option<&'page [u8]>,
    ordinal: u32,
}

/// A page's frame in Pages: its offset, stored and decoded lengths and CRC32C.
#[derive(Clone, Copy)]
struct Frame {
    at: u64,
    stored: u32,
    decoded: u32,
    crc: u32,
}

/// One `PageIndex` row: the page's part, whether it is stored raw, its frame, block span, owner,
/// fence end and ordinal.
#[derive(Clone, Copy)]
struct IndexRow {
    part: Part,
    raw: bool,
    frame: Frame,
    blocks: (u32, u32),
    owner: u32,
    fence_end: u32,
    ordinal: u32,
}

const _: () = assert!(
    size_of::<IndexRow>() == size_of::<Frame>() + 6 * size_of::<u32>(),
    "a row is its frame, five words, and one word for part and raw with their padding",
);

/// The rows and fences of the pages emitted so far.
#[derive(Default)]
struct Rows {
    rows: Vec<IndexRow>,
    fences: Vec<u8>,
}

impl Rows {
    fn push(&mut self, page: &Emitted<'_>, frame: &Frame) -> Result<(), StoreError> {
        let at = length(self.rows.len())?;
        if let Some(fence) = page.fence {
            extend(&mut self.fences, fence)?;
        }
        let owner = match page.part {
            Part::Runs | Part::Header => at,
            // reason: a More page follows its Header or another More page.
            Part::More => self.rows.last().expect("a More page has a predecessor").owner,
            // reason: the run's header follows its values and claims them when it is emitted.
            Part::Values => u32::MAX,
        };
        if page.part == Part::Header {
            for row in self.rows.iter_mut().rev() {
                if row.part != Part::Values || row.owner != u32::MAX {
                    break;
                }
                row.owner = at;
            }
        }
        spare(&mut self.rows, 1)?;
        self.rows.push(IndexRow {
            part: page.part,
            raw: page.raw,
            frame: *frame,
            blocks: page.blocks,
            owner,
            fence_end: length(self.fences.len())?,
            ordinal: page.ordinal,
        });
        Ok(())
    }
}

/// Page-index rows and fences staged separately so neither grows in memory with the region.
struct PageSpill<'query> {
    rows: std::fs::File,
    fences: std::fs::File,
    pages: u32,
    fence_end: u32,
    owner: u32,
    first_unowned: Option<u32>,
    encoded: Vec<u8>,
    active: &'query dyn Fn() -> bool,
}

impl<'query> PageSpill<'query> {
    fn new(
        scratch: &std::path::Path,
        active: &'query dyn Fn() -> bool,
    ) -> Result<Self, StoreError> {
        Ok(Self {
            rows: tempfile::tempfile_in(scratch).map_err(StoreError::Create)?,
            fences: tempfile::tempfile_in(scratch).map_err(StoreError::Create)?,
            pages: 0,
            fence_end: 0,
            owner: 0,
            first_unowned: None,
            encoded: Vec::with_capacity(super::ROW),
            active,
        })
    }

    fn push(&mut self, page: &Emitted<'_>, frame: &Frame) -> Result<(), StoreError> {
        crate::import::require_active(Some(self.active))?;
        if let Some(fence) = page.fence {
            self.fences.write_all(fence).map_err(StoreError::Write)?;
            self.fence_end =
                self.fence_end.checked_add(length(fence.len())?).ok_or(StoreError::SizeOverflow)?;
        }
        let at = self.pages;
        let owner = match page.part {
            Part::Runs | Part::Header => at,
            Part::More => self.owner,
            Part::Values => {
                let _ = self.first_unowned.get_or_insert(at);
                u32::MAX
            }
        };
        if page.part == Part::Header
            && let Some(first) = self.first_unowned.take()
        {
            let owner_at = wide(super::ROW - 3 * size_of::<u32>());
            for position in first..at {
                crate::import::require_active(Some(self.active))?;
                let offset = u64::from(position) * wide(super::ROW) + owner_at;
                self.rows.write_all_at(&at.to_le_bytes(), offset).map_err(StoreError::Write)?;
            }
        }
        self.encoded.clear();
        encode_index_row(
            &mut self.encoded,
            &IndexRow {
                part: page.part,
                raw: page.raw,
                frame: *frame,
                blocks: page.blocks,
                owner,
                fence_end: self.fence_end,
                ordinal: page.ordinal,
            },
        );
        self.rows.write_all(&self.encoded).map_err(StoreError::Write)?;
        self.owner = owner;
        self.pages = at.checked_add(1).ok_or(StoreError::CountOverflow)?;
        Ok(())
    }

    fn write(self, last: &[u8], output: &mut Output<'_>) -> Result<(), StoreError> {
        if self.pages == 0 {
            return Ok(());
        }
        let mut buffer = vec![0; PAGE];
        for mut file in [self.rows, self.fences] {
            file.rewind().map_err(StoreError::Read)?;
            loop {
                crate::import::require_active(Some(self.active))?;
                let bytes = file.read(&mut buffer).map_err(StoreError::Read)?;
                if bytes == 0 {
                    break;
                }
                output.write(buffer.get(..bytes).expect("read returns a buffer extent"))?;
            }
        }
        output.write(last)
    }
}

/// Where the paginator's pages go.
trait Emit {
    fn page(&mut self, page: Emitted<'_>) -> Result<(), StoreError>;
    /// One array page of segment `segment` whose first array has slot `first`.
    fn array_page(&mut self, page: &[u8], segment: u32, first: u32) -> Result<(), StoreError>;
}

/// Where a long run's values stand: its first value page and the value bytes emitted.
struct Long {
    first: u32,
    emitted: u64,
    /// The first version whose value is not wholly emitted.
    version: usize,
}

/// A page's fence: the shortest prefix of `key` after `previous`, the key before it, or the
/// whole first key of the region, so a key before it reaches no page.
fn separator<'key>(previous: Option<&[u8]>, key: &'key [u8]) -> &'key [u8] {
    let Some(previous) = previous else { return key };
    // reason: the shorter key bounds the common prefix, which is what is counted.
    let common = previous.iter().zip(key).take_while(|(previous, key)| previous == key).count();
    // reason: the prefix is cut to at most the key's length.
    key.get(..(common + 1).min(key.len())).expect("a prefix within the key")
}

/// The current key's versions in its segment while they can still form an array: their block
/// offsets and value bytes, all of one tag and length.
#[derive(Default)]
struct Held {
    offsets: Vec<u32>,
    values: Vec<u8>,
    tag: u8,
    len: usize,
    /// Whether a version of the segment went inline, so none of it forms an array.
    inline: bool,
}

/// An array the current entry names: its segment in the region, its slot among that segment's
/// arrays and, unless full, its first and last offset in the segment.
#[derive(Clone, Copy)]
struct Named {
    segment: u32,
    slot: u32,
    partial: Option<(u8, u8)>,
}

const _: () = assert!(
    size_of::<Named>() == 3 * size_of::<u32>(),
    "a named array is two words, and its tag and two offsets share the third",
);

/// The array page under construction: its arrays' offsets and bytes, and its first slot.
#[derive(Default)]
struct ArrayPage {
    offsets: Vec<u16>,
    body: Vec<u8>,
    first: u32,
}

/// An array's encoded length: flags, bitmap unless full, value length, the window of `width`
/// bytes from `low`, the first value and each later version's window.
fn array_len(versions: usize, len: usize, low: usize, width: usize) -> usize {
    1 + if versions == widen(SEGMENT) { 0 } else { 4 }
        + compact_len(wide(len))
        + compact_len(wide(low))
        + compact_len(wide(width))
        + len
        + (versions - 1) * width
}

/// The bit of block offset `offset` in its segment, where the region's first block lies `shift`
/// blocks into the segment.
fn segment_bit(offset: u32, shift: u32) -> u8 {
    // reason: an array region lies in one segment, so a shifted offset is below 32.
    u8::try_from(offset + shift).expect("an offset in a segment")
}

/// The block offset in the region of bit `bit` of the segment starting at block `start`, in a
/// region whose first block is `first_block`.
fn bit_offset(start: u64, first_block: u32, bit: u32) -> u32 {
    // reason: the caller checked that every bit from first to last lies inside the domain.
    u32::try_from(start + u64::from(bit) - u64::from(first_block))
        .expect("an offset in the domain fits u32")
}

/// The window of `versions` values, `len` bytes each, that changes after the first: (low,
/// width).
fn window(values: &[u8], versions: usize, len: usize) -> (usize, usize) {
    // reason: the values hold `versions` versions of `len` bytes each.
    let base = values.get(..len).expect("the values hold their first version");
    let (mut low, mut high) = (len, 0);
    for index in 1..versions {
        // reason: the values hold `versions` versions of `len` bytes each.
        let value =
            values.get(index * len..(index + 1) * len).expect("the values hold every version");
        // reason: both sides are `len` bytes.
        if let Some(first) = value.iter().zip(base).position(|(ours, theirs)| ours != theirs) {
            // reason: both sides are `len` bytes.
            let from_end =
                value.iter().rev().zip(base.iter().rev()).position(|(ours, theirs)| ours != theirs);
            // reason: a differing byte exists, so one differs from the end too.
            let last = len - from_end.expect("a differing byte from the end");
            low = low.min(first);
            high = high.max(last);
        }
    }
    if low < high { (low, high - low) } else { (0, 0) }
}

/// Cuts a key-ordered source into pages.
struct Paginator<'emit> {
    kind: PayloadKind,
    domain: Domain,
    block_width: usize,
    /// The bytes of the bitmap of the region's segments that an entry with arrays carries.
    bitmap: usize,
    emit: &'emit mut dyn Emit,
    pages: u32,
    body: Vec<u8>,
    offsets: Vec<u16>,
    /// The Runs page under construction as it is emitted.
    page: Vec<u8>,
    /// Whether every entry of the Runs page under construction has arrays.
    raw: bool,
    /// The ordinal of the Runs page's first entry.
    ordinal: u32,
    /// The Runs page's fence, the shortest prefix of its first key after `previous`.
    first: Vec<u8>,
    /// The key of the last finished run, none before the first.
    previous: Option<Vec<u8>>,
    span: Option<(u32, u32)>,
    /// The current entry's key, while one is open.
    key: Vec<u8>,
    open: bool,
    blocks: Vec<u32>,
    ends: Vec<u64>,
    values: Vec<u8>,
    long: Option<Long>,
    header: Vec<u8>,
    counts: Counts,
    maxima: Maxima,
    /// Logical writes per block offset, in a pass that counts them.
    logical: Option<Vec<u32>>,
    /// Whether the region forms arrays: it lies in one segment.
    arrays: bool,
    held: Held,
    named: Vec<Named>,
    /// The first block offset of the current entry's first array and the last of its last.
    array_span: Option<(u32, u32)>,
    array_page: ArrayPage,
    /// The array page under construction as it is emitted.
    array_bytes: Vec<u8>,
    /// The next array's slot.
    slot: u32,
}

impl<'emit> Paginator<'emit> {
    /// A paginator of `pass` into `emit`; one that counts holds a logical write count per block
    /// of the domain.
    fn new(pass: Pass, emit: &'emit mut dyn Emit) -> Result<Self, StoreError> {
        let Pass { kind, domain, arrays, counting } = pass;
        let logical = if counting {
            let blocks = widen(domain.last - domain.first) + 1;
            let mut logical = Vec::new();
            exact(&mut logical, blocks)?;
            logical.resize(blocks, 0);
            Some(logical)
        } else {
            None
        };
        Ok(Self {
            kind,
            domain,
            block_width: if u16::try_from(domain.last - domain.first).is_ok() { 2 } else { 4 },
            bitmap: widen(segments(domain).div_ceil(8)),
            emit,
            pages: 0,
            body: Vec::new(),
            offsets: Vec::new(),
            page: Vec::new(),
            raw: true,
            ordinal: 0,
            first: Vec::new(),
            previous: None,
            span: None,
            key: Vec::new(),
            open: false,
            blocks: Vec::new(),
            ends: Vec::new(),
            values: Vec::new(),
            long: None,
            header: Vec::new(),
            counts: Counts::default(),
            maxima: Maxima::default(),
            logical,
            arrays,
            held: Held::default(),
            named: Vec::new(),
            array_span: None,
            array_page: ArrayPage::default(),
            array_bytes: Vec::new(),
            slot: 0,
        })
    }

    /// The current entry's ordinal.
    fn entry(&self) -> u32 {
        // reason: `start` refuses an entry count past u32.
        u32::try_from(self.counts.runs - 1).expect("an entry ordinal fits u32")
    }

    fn page(&mut self, page: Emitted<'_>) -> Result<(), StoreError> {
        self.emit.page(page)?;
        let Some(pages) = self.pages.checked_add(1) else { return Err(StoreError::InvalidExtent) };
        self.pages = pages;
        Ok(())
    }

    /// Ends the current entry and starts the entry of `key`.
    fn start(&mut self, key: &[u8]) -> Result<(), StoreError> {
        self.finish()?;
        self.key.clear();
        extend(&mut self.key, key)?;
        self.open = true;
        self.maxima.key = self.maxima.key.max(length(key.len())?);
        self.counts.runs += 1;
        if self.counts.runs > u64::from(u32::MAX) {
            return Err(StoreError::InvalidExtent);
        }
        Ok(())
    }

    /// `block`'s offset in the region, which follows the current entry's last version.
    fn offset(&self, block: u32) -> Result<u32, StoreError> {
        if block < self.domain.first || block > self.domain.last {
            return Err(StoreError::InvalidExtent);
        }
        let offset = block - self.domain.first;
        let last = match self.held.offsets.last() {
            Some(held) => Some(held),
            None => self.blocks.last(),
        };
        if last.is_some_and(|last| *last >= offset) {
            return Err(StoreError::InvalidOrder);
        }
        Ok(offset)
    }

    /// Counts a version at block offset `offset`, one logical write.
    fn count(&mut self, offset: u32) {
        self.counts.rows += 1;
        if let Some(counts) = &mut self.logical {
            // reason: an offset lies in the domain, which the counts cover block by block.
            let count = counts.get_mut(widen(offset)).expect("a count for the block");
            *count += 1;
        }
    }

    fn row(&mut self, row: &Row) -> Result<(), StoreError> {
        let value = stored(self.kind, row.key(), row.block, row.payload())?;
        if !self.open || self.key.as_slice() < row.key() {
            self.start(row.key())?;
        } else if self.key.as_slice() > row.key() {
            return Err(StoreError::InvalidOrder);
        }
        let offset = self.offset(row.block)?;
        self.count(offset);
        if let Some((_, bytes)) = value {
            self.maxima.value = self.maxima.value.max(length(bytes.len() + 1)?);
        }
        if self.arrays && !self.held.inline {
            let held = &self.held;
            let joins = match value {
                Some((tag, bytes)) => {
                    if held.offsets.is_empty() {
                        array_len(widen(SEGMENT), bytes.len(), 0, 0) <= ARRAY
                    } else {
                        held.tag == tag && held.len == bytes.len()
                    }
                }
                None => false,
            };
            if let (true, Some((tag, bytes))) = (joins, value) {
                if self.held.offsets.is_empty() {
                    self.held.tag = tag;
                    self.held.len = bytes.len();
                }
                spare(&mut self.held.offsets, 1)?;
                self.held.offsets.push(offset);
                extend(&mut self.held.values, bytes)?;
                return Ok(());
            }
            self.held.inline = true;
            self.spill()?;
        }
        match value {
            None => self.version(offset, 0),
            Some((tag, bytes)) => self.inline(offset, tag, bytes),
        }
    }

    /// Appends a version to the current entry's inline run: its stored value's tag and bytes.
    fn inline(&mut self, offset: u32, tag: u8, bytes: &[u8]) -> Result<(), StoreError> {
        self.version(offset, wide(bytes.len()) + 1)?;
        self.part(&[tag])?;
        self.part(bytes)
    }

    /// Appends a version at block offset `offset` to the current entry's inline run; its stored
    /// value, `len` bytes with its tag first and none for a deletion, follows in parts.
    fn version(&mut self, offset: u32, len: u64) -> Result<(), StoreError> {
        spare(&mut self.blocks, 1)?;
        self.blocks.push(offset);
        let emitted = match &self.long {
            Some(long) => long.emitted,
            None => 0,
        };
        spare(&mut self.ends, 1)?;
        self.ends.push(emitted + wide(self.values.len()) + len);
        self.overflow()
    }

    /// Appends the next part of the last version's stored value.
    fn part(&mut self, bytes: &[u8]) -> Result<(), StoreError> {
        extend(&mut self.values, bytes)?;
        self.overflow()
    }

    /// Moves an entry that outgrows a page to value pages, and emits its whole value pages. An
    /// entry only grows, so it moves at the same point whether its values arrive whole or in
    /// parts.
    fn overflow(&mut self) -> Result<(), StoreError> {
        if self.long.is_none() && 4 + self.encoded() > PAGE {
            self.flush()?;
            self.long = Some(Long { first: self.pages, emitted: 0, version: 0 });
        }
        while self.long.is_some() && self.values.len() >= PAGE {
            self.values_page(PAGE)?;
        }
        Ok(())
    }

    /// Moves the held versions to the inline run, in block order.
    fn spill(&mut self) -> Result<(), StoreError> {
        let mut held = mem::take(&mut self.held);
        let (tag, len) = (held.tag, held.len);
        for (index, offset) in held.offsets.iter().enumerate() {
            // reason: the held values hold one version of `len` bytes per offset.
            let value = held
                .values
                .get(index * len..(index + 1) * len)
                .expect("the held values hold every version");
            self.inline(*offset, tag, value)?;
        }
        held.offsets.clear();
        held.values.clear();
        self.held = held;
        Ok(())
    }

    /// The bitmap of the held versions in their segment, whose first block lies `shift` blocks
    /// into it.
    fn held_bitmap(&self, shift: u32) -> u32 {
        let mut bitmap = 0_u32;
        for offset in &self.held.offsets {
            // reason: a shifted offset is below the 32 bits of the bitmap.
            bitmap |= 1_u32
                .checked_shl(u32::from(segment_bit(*offset, shift)))
                .expect("a bit within the bitmap");
        }
        bitmap
    }

    /// Ends the segment's held versions: an array if they are enough and it fits, else inline.
    fn settle(&mut self) -> Result<(), StoreError> {
        let versions = self.held.offsets.len();
        if versions == 0 {
            self.held.inline = false;
            return Ok(());
        }
        let len = self.held.len;
        let (low, width) = window(&self.held.values, versions, len);
        let encoded = array_len(versions, len, low, width);
        if versions < ARRAY_VERSIONS || encoded > ARRAY {
            self.spill()?;
            self.held.inline = false;
            return Ok(());
        }
        let shift = self.domain.first % SEGMENT;
        let full = versions == widen(SEGMENT);
        let bitmap = self.held_bitmap(shift);
        let building = &self.array_page;
        if 2 + 2 * (building.offsets.len() + 1) + building.body.len() + encoded > ARRAY_PAGE {
            self.flush_arrays()?;
        }
        let page = &mut self.array_page;
        if page.offsets.is_empty() {
            page.first = self.slot;
        }
        spare(&mut page.offsets, 1)?;
        // reason: the page is flushed before its body passes ARRAY_PAGE, which fits a u16.
        page.offsets.push(u16::try_from(page.body.len()).expect("an array page body fits u16"));
        spare(&mut page.body, encoded)?;
        page.body.push(self.held.tag | (u8::from(full) << 4_u32));
        if !full {
            page.body.extend(bitmap.to_le_bytes());
        }
        compact(&mut page.body, wide(len));
        compact(&mut page.body, wide(low));
        compact(&mut page.body, wide(width));
        let values = &self.held.values;
        // reason: the held values hold `versions` versions of `len` bytes, and the window lies in each.
        page.body.extend_from_slice(values.get(..len).expect("the held values hold a version"));
        for index in 1..versions {
            let at = index * len + low;
            // reason: the held values hold `versions` versions of `len` bytes, and the window lies in each.
            let changing = values.get(at..at + width).expect("the window lies in a version");
            page.body.extend_from_slice(changing);
        }
        // reason: a held segment holds its first and last version.
        let (first, last) = (
            *self.held.offsets.first().expect("a held segment has a first version"),
            *self.held.offsets.last().expect("a held segment has a last version"),
        );
        spare(&mut self.named, 1)?;
        self.named.push(Named {
            segment: 0,
            slot: self.slot,
            partial: if !full {
                Some((segment_bit(first, shift), segment_bit(last, shift)))
            } else {
                None
            },
        });
        self.array_span = Some((first, last));
        let Some(slot) = self.slot.checked_add(1) else { return Err(StoreError::InvalidExtent) };
        self.slot = slot;
        self.counts.arrays += 1;
        self.held.offsets.clear();
        self.held.values.clear();
        self.held.inline = false;
        Ok(())
    }

    /// Emits the array page under construction.
    fn flush_arrays(&mut self) -> Result<(), StoreError> {
        if self.array_page.offsets.is_empty() {
            return Ok(());
        }
        let page = mem::take(&mut self.array_page);
        let table = 2 + 2 * page.offsets.len();
        let mut bytes = mem::take(&mut self.array_bytes);
        bytes.clear();
        reserve(&mut bytes, table + page.body.len())?;
        // reason: an array page holds at most ARRAY_PAGE bytes, which fit a u16.
        let count = u16::try_from(page.offsets.len()).expect("an array page's count fits u16");
        // reason: an array page holds at most ARRAY_PAGE bytes, which fit a u16.
        let table_end = u16::try_from(table).expect("an array page's table fits u16");
        bytes.extend(count.to_le_bytes());
        for offset in &page.offsets {
            bytes.extend((offset + table_end).to_le_bytes());
        }
        bytes.extend_from_slice(&page.body);
        let emitted = self.emit.array_page(&bytes, 0, page.first);
        self.array_bytes = bytes;
        emitted?;
        self.counts.array_pages += 1;
        self.array_page = ArrayPage { offsets: page.offsets, body: page.body, first: 0 };
        self.array_page.offsets.clear();
        self.array_page.body.clear();
        Ok(())
    }

    /// The bytes of the current entry's arrays: bitmap, then per array its slot word and partial
    /// offsets.
    fn named_len(&self) -> usize {
        if self.named.is_empty() {
            return 0;
        }
        self.bitmap
            + self
                .named
                .iter()
                .map(|named| {
                    compact_len((u64::from(named.slot) << 1) | u64::from(named.partial.is_some()))
                        + if named.partial.is_some() { 2 } else { 0 }
                })
                .sum::<usize>()
    }

    /// The current entry's encoded bytes as a short entry.
    fn encoded(&self) -> usize {
        let count = self.blocks.len();
        let key = self.key.len();
        compact_len(wide(key))
            + key
            + 1
            + self.named_len()
            + compact_len(wide(count))
            + usize::from(count != 0)
            + count * (self.block_width + 4)
            + self.values.len()
    }

    /// Emits the next `bytes` of the long run's values as one value page.
    fn values_page(&mut self, bytes: usize) -> Result<(), StoreError> {
        let ordinal = self.entry();
        // reason: value pages are emitted only for a long run.
        let long = self.long.as_mut().expect("a value page follows a long run");
        let (from, to) = (long.emitted, long.emitted + wide(bytes));
        // reason: the run's value ends cover every byte emitted.
        while *self.ends.get(long.version).expect("an end covers the emitted bytes") <= from {
            long.version += 1;
        }
        let mut last = long.version;
        while last + 1 < self.ends.len() && self.ends.get(last).is_some_and(|end| *end < to) {
            last += 1;
        }
        // reason: every version of the run has a block.
        let blocks = (
            *self.blocks.get(long.version).expect("a block for the first version"),
            *self.blocks.get(last).expect("a block for the last version"),
        );
        long.emitted = to;
        let page = mem::take(&mut self.values);
        // reason: the values hold at least the bytes of the page.
        let result = self.page(Emitted {
            part: Part::Values,
            raw: false,
            bytes: page.get(..bytes).expect("the values hold the page's bytes"),
            blocks,
            fence: None,
            ordinal,
        });
        self.values = page;
        #[expect(
            clippy::disallowed_methods,
            reason = "the values held the page's bytes, as the cut above found"
        )]
        let _ = self.values.drain(..bytes);
        result
    }

    /// Emits the Runs page under construction.
    fn flush(&mut self) -> Result<(), StoreError> {
        if self.offsets.is_empty() {
            return Ok(());
        }
        let table = 2 + 2 * self.offsets.len();
        let mut page = mem::take(&mut self.page);
        page.clear();
        reserve(&mut page, table + self.body.len())?;
        // reason: a Runs page holds at most PAGE bytes, whose offsets fit a u16.
        let count = u16::try_from(self.offsets.len()).expect("a Runs page's count fits u16");
        // reason: a Runs page holds at most PAGE bytes, whose offsets fit a u16.
        let table_end = u16::try_from(table).expect("a Runs page's table fits u16");
        page.extend(count.to_le_bytes());
        for offset in &self.offsets {
            page.extend((offset + table_end).to_le_bytes());
        }
        page.extend_from_slice(&self.body);
        // reason: a Runs page under construction holds a run, so its span is set.
        let span = self.span.take().expect("a Runs page has a span");
        let first = mem::take(&mut self.first);
        let emitted = self.page(Emitted {
            part: Part::Runs,
            raw: self.raw,
            bytes: &page,
            blocks: span,
            fence: Some(&first),
            ordinal: self.ordinal,
        });
        self.page = page;
        emitted?;
        self.first = first;
        self.first.clear();
        self.body.clear();
        self.offsets.clear();
        self.raw = true;
        Ok(())
    }

    /// Appends the entry header to `out`, with `end_width` bytes per value end.
    fn encode_header(&self, out: &mut Vec<u8>) {
        let key = &self.key;
        let end_width =
            if self.ends.last().is_some_and(|end| *end > u64::from(u32::MAX)) { 8_u8 } else { 4 };
        compact(out, wide(key.len()));
        out.extend_from_slice(key);
        if self.named.is_empty() {
            out.push(0);
        } else {
            out.push(1);
            let bitmap = out.len();
            out.resize(bitmap + self.bitmap, 0);
            for named in &self.named {
                // reason: the bitmap has a bit for each segment of the region, and a named segment lies in it.
                let byte = out
                    .get_mut(bitmap + widen(named.segment / 8))
                    .expect("a named segment has a bitmap bit");
                // the bit within its byte is the segment modulo eight
                *byte |= 1_u8.wrapping_shl(named.segment);
            }
            for named in &self.named {
                compact(out, (u64::from(named.slot) << 1) | u64::from(named.partial.is_some()));
                if let Some((first, last)) = named.partial {
                    out.extend([first, last]);
                }
            }
        }
        compact(out, wide(self.blocks.len()));
        if self.blocks.is_empty() {
            return;
        }
        out.push(end_width);
        for block in &self.blocks {
            // reason: a block width is two or four bytes of the four of a block.
            out.extend(
                block.to_le_bytes().get(..self.block_width).expect("a block width within a word"),
            );
        }
        for end in &self.ends {
            // reason: an end width is four or eight bytes of the eight of an end.
            out.extend(
                end.to_le_bytes()
                    .get(..usize::from(end_width))
                    .expect("an end width within a word"),
            );
        }
    }

    /// Emits the rest of the current entry's long run, whose versions span the block offsets
    /// `first` to `last`: its remaining values, then its `header` in pages, which ends with the
    /// run's first value page.
    fn finish_long(
        &mut self,
        started: Long,
        header: &mut Vec<u8>,
        first: u32,
        last: u32,
    ) -> Result<(), StoreError> {
        self.long = Some(started);
        if !self.values.is_empty() {
            self.values_page(self.values.len())?;
        }
        // reason: restored above.
        let long = self.long.take().expect("the long run was restored above");
        header.extend(long.first.to_le_bytes());
        self.maxima.header = self.maxima.header.max(wide(header.len()));
        let key = mem::take(&mut self.key);
        let fence = separator(self.previous.as_deref(), &key);
        let ordinal = self.entry();
        #[expect(
            clippy::disallowed_methods,
            reason = "chunks panics on a size of zero, and PAGE is a nonzero constant"
        )]
        let parts = header.chunks(PAGE);
        for (index, part) in parts.enumerate() {
            self.page(Emitted {
                part: if index == 0 { Part::Header } else { Part::More },
                raw: false,
                bytes: part,
                blocks: (first, last),
                fence: if index == 0 { Some(fence) } else { None },
                ordinal,
            })?;
        }
        self.key = key;
        Ok(())
    }

    /// Ends the current entry.
    fn finish(&mut self) -> Result<(), StoreError> {
        if !self.open {
            return Ok(());
        }
        self.settle()?;
        // An entry whose versions are all in arrays outgrows a page by its key and arrays alone,
        // which no version's overflow saw.
        self.overflow()?;
        let inline = match (self.blocks.first(), self.blocks.last()) {
            (Some(first), Some(last)) => Some((*first, *last)),
            (None, _) | (_, None) => None,
        };
        // reason: an entry holds a version inline or in an array.
        let span = match (inline, self.array_span) {
            (Some(inline), Some(array)) => (inline.0.min(array.0), inline.1.max(array.1)),
            (Some(span), None) | (None, Some(span)) => span,
            (None, None) => unreachable!("an entry without versions"),
        };
        let mut header = mem::take(&mut self.header);
        header.clear();
        // A long run's header ends with its first value page.
        reserve(&mut header, self.encoded() + 4)?;
        self.encode_header(&mut header);
        match self.long.take() {
            None => {
                let encoded = header.len() + self.values.len();
                if 2 + 2 * (self.offsets.len() + 1) + self.body.len() + encoded > PAGE {
                    self.flush()?;
                }
                if self.offsets.is_empty() {
                    extend(&mut self.first, separator(self.previous.as_deref(), &self.key))?;
                    self.ordinal = self.entry();
                }
                self.raw &= !self.named.is_empty();
                spare(&mut self.offsets, 1)?;
                // reason: a Runs page is flushed before its body passes PAGE, whose offsets fit a u16.
                self.offsets
                    .push(u16::try_from(self.body.len()).expect("a Runs page body fits u16"));
                spare(&mut self.body, encoded)?;
                self.body.extend_from_slice(&header);
                self.body.extend_from_slice(&self.values);
                self.span = Some(match self.span {
                    Some((min, max)) => (min.min(span.0), max.max(span.1)),
                    None => span,
                });
            }
            Some(started) => {
                let (first, last) = span;
                self.finish_long(started, &mut header, first, last)?;
            }
        }
        self.header = header;
        // The finished key becomes the previous one, whose buffer holds the next key.
        let finished = mem::take(&mut self.key);
        let previous = self.previous.get_or_insert_with(Vec::new);
        self.key = mem::replace(previous, finished);
        self.open = false;
        self.blocks.clear();
        self.ends.clear();
        self.values.clear();
        self.named.clear();
        self.array_span = None;
        Ok(())
    }

    fn end(mut self) -> Result<Paginated, StoreError> {
        self.finish()?;
        self.flush()?;
        self.flush_arrays()?;
        self.counts.pages = u64::from(self.pages);
        #[expect(
            clippy::disallowed_methods,
            reason = "an empty region has no run, and its last key is empty"
        )]
        let last = self.previous.unwrap_or_default();
        // reason: the counts hold one entry per block of the domain, which the range covers.
        let logical = match self.logical {
            Some(logical) => logical
                .into_iter()
                .zip(self.domain.first..=self.domain.last)
                .filter(|(writes, _)| *writes != 0)
                .map(|(writes, block)| (block, writes))
                .collect(),
            None => BTreeMap::new(),
        };
        Ok(Paginated { pages: self.pages, counts: self.counts, maxima: self.maxima, last, logical })
    }
}

/// A file range region's merge into its paginator: its keys in order, each with the arrays its
/// kept segments hold and then its inline versions, whose stored values follow in parts.
pub(crate) struct Merging<'merge, 'emit> {
    paginator: &'merge mut Paginator<'emit>,
}

impl Merging<'_, '_> {
    /// Starts the entry of `key`, which follows the previous key.
    pub(crate) fn key(&mut self, key: &[u8]) -> Result<(), StoreError> {
        self.paginator.start(key)
    }

    /// Names an array of the current entry, after its arrays in earlier segments: in segment
    /// `segment` of the region, at slot `slot` among that segment's arrays, holding versions at
    /// the blocks `present` sets in the segment.
    pub(crate) fn array(
        &mut self,
        segment: u32,
        slot: u32,
        present: u32,
    ) -> Result<(), StoreError> {
        let paginator = &mut *self.paginator;
        let domain = paginator.domain;
        let start = u64::from(domain.first / SEGMENT + segment) * u64::from(SEGMENT);
        // An array holds a version, so `present` has a bit set.
        let (first, last) = (present.trailing_zeros(), SEGMENT - 1 - present.leading_zeros());
        if start + u64::from(first) < u64::from(domain.first)
            || start + u64::from(last) > u64::from(domain.last)
        {
            return Err(StoreError::InvalidExtent);
        }
        // reason: first and last are bit positions of a u32, so below 32.
        let (low, high) = (
            u8::try_from(first).expect("a bit position fits u8"),
            u8::try_from(last).expect("a bit position fits u8"),
        );
        spare(&mut paginator.named, 1)?;
        paginator.named.push(Named {
            segment,
            slot,
            partial: if present != u32::MAX { Some((low, high)) } else { None },
        });
        paginator.array_span = Some(match paginator.array_span {
            Some((from, _)) => (from, bit_offset(start, domain.first, last)),
            None => (bit_offset(start, domain.first, first), bit_offset(start, domain.first, last)),
        });
        paginator.counts.arrays += 1;
        for bit in (first..=last).filter(|bit| present.unbounded_shr(*bit) & 1 != 0) {
            paginator.count(bit_offset(start, domain.first, bit));
        }
        Ok(())
    }

    /// Appends an inline version of the current entry at `block`; its stored value, `len` bytes
    /// with its tag first and none for a deletion, follows in [`Merging::part`]s.
    pub(crate) fn version(&mut self, block: u32, len: u64) -> Result<(), StoreError> {
        let offset = self.paginator.offset(block)?;
        self.paginator.count(offset);
        let Ok(value) = u32::try_from(len) else { return Err(StoreError::InvalidExtent) };
        self.paginator.maxima.value = self.paginator.maxima.value.max(value);
        self.paginator.version(offset, len)
    }

    /// Appends the next part of the last version's stored value.
    pub(crate) fn part(&mut self, bytes: &[u8]) -> Result<(), StoreError> {
        self.paginator.part(bytes)
    }

    /// Appends a version of the current entry as its row.
    pub(crate) fn row(&mut self, row: &Row) -> Result<(), StoreError> {
        self.paginator.row(row)
    }
}

/// A file range region's array pages, copied after its `PageIndex` from its kept segments in
/// segment order.
pub(crate) struct Copying<'copy, 'out> {
    output: &'copy mut Output<'out>,
    domain: Domain,
    index: &'copy mut Vec<u8>,
    pages: u64,
    /// The largest stored value of the copied segments, whose arrays' values it bounds.
    value: u32,
    buffer: Vec<u8>,
}

impl Copying<'_, '_> {
    /// Copies the array pages of `segment`, a kept segment's region within this region's domain
    /// and after the segments copied before it: its stored frames byte for byte, checked against
    /// its Array pages CRC32C as they stream, and its `ArrayIndex` rows with only their segment
    /// moved to this region's. Slots are unchanged, so the entries naming them stay valid.
    pub(crate) fn segment(&mut self, segment: &mut Pages<'_>) -> Result<(), StoreError> {
        let Some(arrays) = &segment.arrays else { return Ok(()) };
        let shift = segment.descriptor.domain.first / SEGMENT - self.domain.first / SEGMENT;
        self.value = self.value.max(segment.descriptor.maxima.value);
        let (length, crc) = segment.descriptor.sections[ARRAYS];
        let at = segment.base + segment.descriptor.start(ARRAYS);
        if self.buffer.is_empty() {
            exact(&mut self.buffer, PAGE)?;
            self.buffer.resize(PAGE, 0);
        }
        let (buffer, output) = (&mut self.buffer, &mut *self.output);
        let copied = segment.file.with(|file| {
            let (mut copied, mut from, mut left) = (0, at, length);
            while left != 0 {
                // reason: the chunk is at most a page, which the buffer holds.
                let take = usize::try_from(left.min(wide(PAGE))).expect("a chunk fits usize");
                let chunk = buffer.get_mut(..take).expect("the buffer holds a page");
                file.read_exact_at(chunk, from).map_err(StoreError::Read)?;
                copied = crc32c::crc32c_append(copied, chunk);
                output.write(chunk)?;
                from += wide(chunk.len());
                left -= wide(chunk.len());
            }
            Ok(copied)
        })?;
        if copied != crc {
            return Err(segment.error(StoreError::ChecksumMismatch));
        }
        spare(self.index, arrays.len() * ARRAY_ROW)?;
        let (rows, _) = arrays.bytes.as_chunks::<ARRAY_ROW>();
        for (page, row) in rows.iter().enumerate() {
            self.index.extend_from_slice(&row[..10]);
            self.index.extend((arrays.segment(page) + shift).to_le_bytes());
            self.index.extend_from_slice(&row[14..]);
        }
        self.pages += wide(arrays.len());
        Ok(())
    }
}

/// One pagination pass's pages, counts, maxima, last key and logical writes per block.
struct Paginated {
    pages: u32,
    counts: Counts,
    maxima: Maxima,
    last: Vec<u8>,
    logical: BTreeMap<u32, u32>,
}

/// One pagination pass over a region.
#[derive(Clone, Copy)]
struct Pass {
    /// The region's payload kind.
    kind: PayloadKind,
    /// The region's domain.
    domain: Domain,
    /// Whether the region forms arrays.
    arrays: bool,
    /// Whether the pass counts logical writes per block.
    counting: bool,
}

/// Paginates `pass` over `source` into `emit`.
fn paginate(
    pass: Pass,
    source: &mut Source<'_, '_>,
    emit: &mut dyn Emit,
) -> Result<Paginated, StoreError> {
    let mut paginator = Paginator::new(pass, emit)?;
    match source {
        Source::Rows(rows) => rows(&mut |row| paginator.row(&row))?,
        Source::Merged(merged) => merged.entries(&mut Merging { paginator: &mut paginator })?,
    }
    paginator.end()
}

/// Receives one region's rows in key order, a whole pass per call of its source.
pub(crate) type Sink<'closure> = dyn FnMut(Row) -> Result<(), StoreError> + 'closure;

/// A paged region's content, which its writer reads once per pass.
pub(crate) enum Source<'source, 'callback> {
    /// Its rows in key order.
    Rows(&'source mut dyn FnMut(&mut Sink<'_>) -> Result<(), StoreError>),
    /// A file range's kept segments, merged.
    Merged(crate::close::merge::Merged<'source, 'source, 'callback>),
}

/// Writes the region's sections, counting their bytes and CRC32Cs.
struct Output<'out> {
    out: &'out mut dyn Write,
    at: u64,
    crc: u32,
}

impl Output<'_> {
    fn write(&mut self, bytes: &[u8]) -> Result<(), StoreError> {
        self.out.write_all(bytes).map_err(StoreError::Write)?;
        self.crc = crc32c::crc32c_append(self.crc, bytes);
        self.at += wide(bytes.len());
        Ok(())
    }

    fn section(&mut self) -> (u64, u32) {
        let section = (self.at, self.crc);
        self.at = 0;
        self.crc = 0;
        section
    }
}

/// Array pages staged in a scratch file while Keys pages are written, and their `ArrayIndex`.
struct Staged {
    file: Option<std::fs::File>,
    at: u64,
    index: Vec<u8>,
}

/// Compresses each emitted page with the region's dictionary and records its row; array pages
/// are compressed with the same context, which holds no dictionary in a region forming arrays.
struct Compressor<'compress, 'out> {
    encoder: &'compress mut Encoder,
    output: &'compress mut Output<'out>,
    rows: Rows,
    page_spill: Option<PageSpill<'compress>>,
    scratch: &'compress std::path::Path,
    staged: Staged,
}

impl Emit for Compressor<'_, '_> {
    fn page(&mut self, page: Emitted<'_>) -> Result<(), StoreError> {
        let stored = if page.raw { page.bytes } else { self.encoder.compress(page.bytes)? };
        let frame = Frame {
            at: self.output.at,
            stored: length(stored.len())?,
            decoded: length(page.bytes.len())?,
            crc: checksum(page.bytes),
        };
        self.output.write(stored)?;
        match &mut self.page_spill {
            Some(spilled) => spilled.push(&page, &frame),
            None => self.rows.push(&page, &frame),
        }
    }

    fn array_page(&mut self, page: &[u8], segment: u32, first: u32) -> Result<(), StoreError> {
        let compressed = self.encoder.compress(page)?;
        let file = match &mut self.staged.file {
            Some(file) => file,
            None => self
                .staged
                .file
                .insert(tempfile::tempfile_in(self.scratch).map_err(StoreError::Create)?),
        };
        file.write_all(compressed).map_err(StoreError::Write)?;
        self.staged.at += wide(compressed.len());
        spare(&mut self.staged.index, ARRAY_ROW)?;
        ArrayIndex::encode_row(
            &mut self.staged.index,
            &ArrayPageRow {
                len: length(compressed.len())?,
                // reason: an array page holds at most ARRAY_PAGE bytes, which fit a u16.
                decoded: u16::try_from(page.len()).expect("an array page's length"),
                crc: checksum(page),
                segment,
                first,
            },
        );
        Ok(())
    }
}

/// A file's Keys page sample, from which [`Sample::train`] trains its dictionary: one
/// contiguous buffer of sampled pages and their sizes. Every page is kept until the sample
/// exceeds [`SAMPLE`]; then every other one is dropped and the interval between sampled pages
/// doubles. The buffer grows with its pages to at most a page past [`SAMPLE`].
#[derive(Default)]
pub(crate) struct Sample {
    bytes: Vec<u8>,
    sizes: Vec<usize>,
    /// The sample takes every `every`th page.
    every: u32,
    pages: u32,
}

/// Samples the Keys pages of one region.
struct Sampler<'sample> {
    sample: &'sample mut Sample,
}

impl Emit for Sampler<'_> {
    fn page(&mut self, page: Emitted<'_>) -> Result<(), StoreError> {
        let sample = &mut *self.sample;
        if sample.pages.is_multiple_of(sample.every) {
            let needed = sample.bytes.len() + page.bytes.len();
            if needed > sample.bytes.capacity() {
                let grown = (2 * sample.bytes.capacity()).clamp(needed, SAMPLE + PAGE);
                exact(&mut sample.bytes, grown)?;
            }
            sample.bytes.extend_from_slice(page.bytes);
            spare(&mut sample.sizes, 1)?;
            sample.sizes.push(page.bytes.len());
            while sample.bytes.len() > SAMPLE {
                sample.halve();
            }
        }
        sample.pages += 1;
        Ok(())
    }

    fn array_page(&mut self, _: &[u8], _: u32, _: u32) -> Result<(), StoreError> {
        Err(StoreError::MalformedPage)
    }
}

impl Sample {
    /// A sample without pages, taking every page.
    pub(crate) const EMPTY: Self =
        Self { bytes: Vec::new(), sizes: Vec::new(), every: 1, pages: 0 };

    /// Drops every other sampled page, in place, and doubles the interval between sampled pages.
    fn halve(&mut self) {
        let (mut from, mut to) = (0, 0);
        for (index, size) in self.sizes.iter().enumerate() {
            if index % 2 == 0 {
                #[expect(
                    clippy::disallowed_methods,
                    reason = "the sizes sum to the bytes' length, so from..from + size lies within them"
                )]
                self.bytes.copy_within(from..from + size, to);
                to += size;
            }
            from += size;
        }
        self.bytes.truncate(to);
        let mut kept = 0_usize;
        for index in (0..self.sizes.len()).step_by(2) {
            if let Ok([kept_size, size]) = self.sizes.get_disjoint_mut([kept, index]) {
                mem::swap(kept_size, size);
            }
            kept += 1;
        }
        self.sizes.truncate(kept);
        self.every *= 2;
    }

    /// Paginates one region of the file from `source` into the sample; the pagination's
    /// workspace ends with it.
    pub(crate) fn region(
        &mut self,
        kind: PayloadKind,
        domain: Domain,
        mut source: Source<'_, '_>,
    ) -> Result<(), StoreError> {
        if domain.first > domain.last {
            return Err(StoreError::InvalidOrder);
        }
        let _ = paginate(
            Pass { kind, domain, arrays: false, counting: false },
            &mut source,
            &mut Sampler { sample: self },
        )?;
        Ok(())
    }

    /// The file's Keys dictionary: none below [`DICTIONARY_FROM`] sampled bytes, else trained by
    /// zstd in place over the sample with a capacity of the sample over [`SAMPLES_PER_BYTE`], at
    /// most [`DICTIONARY`], which training holds with its work.
    pub(crate) fn train(&self) -> Result<Vec<u8>, StoreError> {
        if self.bytes.len() < DICTIONARY_FROM {
            return Ok(Vec::new());
        }
        let capacity = (self.bytes.len() / SAMPLES_PER_BYTE).min(DICTIONARY);
        let dictionary = zstd::dict::from_continuous(&self.bytes, &self.sizes, capacity)
            .map_err(StoreError::TrainDictionary)?;
        Ok(dictionary)
    }
}

/// Fixed workspace for writing an Index region with staged page rows and no arrays.
pub(crate) const INDEX_WORKSPACE: usize =
    2 * (1 << super::WINDOW_LOG) + 2 * 4 * (1 << super::TABLE_LOG) + 10 * PAGE;

/// A paged region's writing: its payload kind and domain, whether it forms arrays and the file's
/// Keys dictionary its pages compress with, empty for none.
pub(crate) struct Writing<'dictionary> {
    pub kind: PayloadKind,
    pub domain: Domain,
    pub arrays: bool,
    pub dictionary: &'dictionary [u8],
    pub active: Option<&'dictionary dyn Fn() -> bool>,
}

/// The writer's compression context with the region's dictionary loaded.
fn encoder(layout: &Writing<'_>) -> Result<Encoder, StoreError> {
    let mut encoder = Encoder::allocate()?;
    // reason: the logs are small positive constants.
    let window_log = u32::try_from(super::WINDOW_LOG).expect("the window log is positive");
    // reason: the logs are small positive constants.
    let table_log = u32::try_from(super::TABLE_LOG).expect("the table log is positive");
    for parameter in [
        zstd::zstd_safe::CParameter::WindowLog(window_log),
        zstd::zstd_safe::CParameter::HashLog(table_log),
        zstd::zstd_safe::CParameter::ChainLog(table_log),
    ] {
        let _ = encoder.context.set_parameter(parameter).map_err(StoreError::Compress)?;
    }
    if !layout.dictionary.is_empty() {
        let _ = encoder.context.load_dictionary(layout.dictionary).map_err(StoreError::Compress)?;
    }
    Ok(encoder)
}

/// The number of sections of a region: Pages, `PageIndex`, Array pages and `ArrayIndex`.
const SECTIONS: usize = 4;

/// Refuses a layout whose domain is reversed, whose array region leaves one segment or holds a
/// dictionary, or whose dictionary exceeds its bound.
fn check(layout: &Writing<'_>) -> Result<(), StoreError> {
    let domain = layout.domain;
    if domain.first > domain.last {
        return Err(StoreError::InvalidOrder);
    }
    if layout.arrays
        && (domain.first / SEGMENT != domain.last / SEGMENT || !layout.dictionary.is_empty())
    {
        return Err(StoreError::MalformedPage);
    }
    if layout.dictionary.len() > DICTIONARY {
        return Err(StoreError::InvalidExtent);
    }
    Ok(())
}

/// The `PageIndex` of the emitted `rows` of `count` pages, with their fences and the region's
/// `last` key after it; empty for no page.
fn page_index(rows: &Rows, last: &[u8], count: u32) -> Result<Vec<u8>, StoreError> {
    let mut index = Vec::new();
    reserve(&mut index, rows.rows.len() * super::ROW + rows.fences.len() + last.len())?;
    for row in &rows.rows {
        encode_index_row(&mut index, row);
    }
    index.extend_from_slice(&rows.fences);
    index.extend_from_slice(last);
    if count == 0 {
        index.clear();
    }
    Ok(index)
}

fn encode_index_row(index: &mut Vec<u8>, row: &IndexRow) {
    let Frame { at, stored, decoded, crc } = row.frame;
    let (first, final_block) = row.blocks;
    PageIndex::encode_row(
        index,
        &PageRow {
            part: row.part,
            raw: row.raw,
            at,
            len: stored,
            decoded,
            crc,
            first,
            last: final_block,
            owner: row.owner,
            fence_end: row.fence_end,
            ordinal: row.ordinal,
        },
    );
}
/// Writes the `left` bytes of the staged array pages to `output`; returns the buffer it read
/// them through, empty when nothing was staged.
fn replay(
    staged: &mut Option<std::fs::File>,
    mut left: u64,
    output: &mut Output<'_>,
) -> Result<Vec<u8>, StoreError> {
    let mut buffer = Vec::new();
    if let Some(file) = staged {
        file.rewind().map_err(StoreError::Read)?;
        exact(&mut buffer, PAGE)?;
        buffer.resize(PAGE, 0);
        while left != 0 {
            // reason: the chunk is at most a page, which the buffer holds.
            let take = usize::try_from(left.min(wide(PAGE))).expect("a chunk fits usize");
            let chunk = buffer.get_mut(..take).expect("the buffer holds a page");
            file.read_exact(chunk).map_err(StoreError::Read)?;
            output.write(chunk)?;
            left -= wide(chunk.len());
        }
    }
    Ok(buffer)
}

/// Writes one paged region from `source`, read once: Pages, `PageIndex`, Array pages and
/// `ArrayIndex`. A region forming arrays stages their pages in a scratch file under `scratch`; a
/// file range's kept segments copy theirs. Everything the writing holds ends with it. Returns
/// the region's descriptor and its logical writes per block.
pub(crate) fn write(
    out: &mut dyn Write,
    scratch: &std::path::Path,
    layout: &Writing<'_>,
    mut source: Source<'_, '_>,
) -> Result<(Descriptor, BTreeMap<u32, u32>), StoreError> {
    check(layout)?;
    let domain = layout.domain;
    let mut encoder = encoder(layout)?;
    let mut output = Output { out, at: 0, crc: 0 };
    let mut compressor = Compressor {
        encoder: &mut encoder,
        output: &mut output,
        rows: Rows::default(),
        page_spill: layout.active.map(|active| PageSpill::new(scratch, active)).transpose()?,
        scratch,
        staged: Staged { file: None, at: 0, index: Vec::new() },
    };
    let paginated = paginate(
        Pass { kind: layout.kind, domain, arrays: layout.arrays, counting: true },
        &mut source,
        &mut compressor,
    )?;
    let Compressor { encoder: _, output: destination, rows, page_spill, scratch: _, mut staged } =
        compressor;
    let Paginated { pages: count, mut counts, mut maxima, last, logical } = paginated;
    let pages_section = destination.section();
    match page_spill {
        Some(spill) => spill.write(&last, destination)?,
        None => destination.write(&page_index(&rows, &last, count)?)?,
    }
    let index_section = destination.section();
    let buffer = replay(&mut staged.file, staged.at, destination)?;
    let mut array_index = staged.index;
    if let Source::Merged(merged) = &mut source {
        let mut copying = Copying {
            output: destination,
            domain,
            index: &mut array_index,
            pages: 0,
            value: 0,
            buffer,
        };
        merged.arrays(&mut copying)?;
        counts.array_pages = copying.pages;
        maxima.value = maxima.value.max(copying.value);
    }
    let arrays_section = destination.section();
    destination.write(&array_index)?;
    let array_index_section = destination.section();
    let mut sections = [(0, 0); SECTIONS];
    sections[PAGES] = pages_section;
    sections[INDEX] = index_section;
    sections[ARRAYS] = arrays_section;
    sections[ARRAY_INDEX] = array_index_section;
    drop(encoder);
    let descriptor = Descriptor {
        kind: layout.kind,
        domain,
        counts,
        maxima,
        dictionary: if layout.dictionary.is_empty() || counts.rows == 0 {
            (0, 0)
        } else {
            (wide(layout.dictionary.len()), checksum(layout.dictionary))
        },
        sections,
    };
    descriptor.validate(sections.iter().map(|section| section.0).sum())?;
    Ok((descriptor, logical))
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;

    /// The heap held by a completed dictionary sample.
    pub(crate) fn sample_bytes(sample: &Sample) -> usize {
        sample.bytes.capacity() + sample.sizes.capacity() * size_of::<usize>()
    }

    /// A paged writer's fixed workspace beyond its `PageIndex` rows and current run: the file's
    /// dictionary sample, the dictionary and its training work, and a compressed frame, the Runs
    /// page under construction, its emitted copy and the run header, each within two pages, the
    /// array page and a segment's held versions.
    #[expect(
        clippy::as_conversions,
        reason = "a constant has no try_from, and a u32 fits in usize on every target"
    )]
    pub(crate) const WORKSPACE: usize = SAMPLE
        + DICTIONARY
        + super::super::tests::TRAIN_BYTES
        + 4 * 2 * PAGE
        + 2 * ARRAY_PAGE
        + SEGMENT as usize * ARRAY;
}
