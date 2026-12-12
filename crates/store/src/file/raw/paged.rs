//! Paged storage regions (SHUKUZO 3.11).
//!
//! Every version of a key in the region is one Keys entry, and whole entries fill zstd pages of at
//! most `PAGE` decoded bytes. An entry too long for one page puts its values on dedicated value
//! pages and then its header on header pages, so a read decodes the header and the selected
//! value's pages only. A `PageIndex` of fixed-width rows names each page's frame, part, block
//! span, first key and first entry ordinal. A key's versions in one segment of `SEGMENT` blocks
//! may instead form an array: one value and a changing window per later version, on array pages of
//! at most `ARRAY_PAGE` bytes that an `ArrayIndex` names by segment and slot. The `PageIndex`,
//! the `ArrayIndex` and the file's Keys dictionary are read through the store's byte cache like
//! pages, so they are evicted and reloaded under its capacity.

pub mod rows;
pub(crate) mod write;

#[cfg(test)]
pub(crate) mod tests;

pub(crate) use rows::BlockScan;
pub(crate) use write::{Compression, Copying, Merging, Sample, Sink, Source, write};

use core::num::NonZero;
use core::ops::{Bound, ControlFlow, RangeInclusive};
use std::os::unix::fs::FileExt as _;
use std::sync::Arc;

use parity_scale_codec::{Decode, Encode};

use crate::StoreError;
use crate::cache::{Cache, Frame, Role};
use crate::file::Domain;
use crate::file::raw::{
    PayloadKind, Reads, Workspace, add, bound, checksum, field, frame_bytes, frame_header,
    local_error, read_compact, read_shared, shared_bytes, size,
};

/// A `u32` position or count as an index.
fn widen(value: u32) -> usize {
    usize::try_from(value).expect("a u32 fits in usize on every target")
}

/// A length or index as 64 bits.
fn wide(value: usize) -> u64 {
    u64::try_from(value).expect("a usize fits in u64 on every target")
}

/// A page, run or length of a validated region as the `u32` the writer stored.
fn narrow(value: usize) -> u32 {
    u32::try_from(value).expect("a validated region's pages and runs fit in u32")
}

/// The `N` bytes at `at` of `bytes`, which a checked row or entry holds.
fn chunk<const N: usize>(bytes: &[u8], at: usize) -> [u8; N] {
    *bytes.get(at..).and_then(<[u8]>::first_chunk::<N>).expect("a checked row holds the word")
}

/// The largest decoded page, and the length of every value page but a run's last.
pub(crate) const PAGE: usize = 64 << 10;
/// The fewest bytes a Runs page's run takes with its table offset: two for the offset, then its
/// key length, flags, a one-byte bitmap and array word, and an empty version count; a run with a
/// version takes more.
const RUN_BYTES: u64 = 7;
/// The largest trained dictionary.
pub(crate) const DICTIONARY: usize = 256 << 10;
/// The writer's strided page sample, from which it trains the file's Keys dictionary.
pub(crate) const SAMPLE: usize = 8 << 20;
/// A file whose sample holds fewer decoded bytes keeps no dictionary.
pub(crate) const DICTIONARY_FROM: usize = 2 << 20;
/// Sample bytes per dictionary byte.
pub(crate) const SAMPLES_PER_BYTE: usize = 32;
/// The entropy tables a zstd 1.5.7 decompression context builds from a loaded dictionary.
const DICTIONARY_TABLES: u64 = 32 << 10;
/// The window a paged writer's compression context searches: a page after the largest
/// dictionary.
pub(crate) const WINDOW_LOG: i32 = 19;
/// The hash and chain table logs of a paged writer's compression context at every level.
pub(crate) const TABLE_LOG: i32 = 17;
/// The blocks one array spans at most: a segment, whose versions a `u32` bitmap names.
pub(crate) const SEGMENT: u32 = crate::store::SEGMENT_BLOCKS;
/// The largest decoded array page.
pub(crate) const ARRAY_PAGE: usize = 4 << 10;
/// The largest array: one alone on a page, after its `u16` count and `u16` offset.
pub(crate) const ARRAY: usize = ARRAY_PAGE - 4;
/// The fewest versions of a key in one segment that form an array.
pub(crate) const ARRAY_VERSIONS: usize = 16;
/// The width in bytes of a run's value ends when they exceed 32 bits; otherwise it is 4.
const WIDE_END: usize = 8;

// reason: the window holds one page after the largest dictionary.
const _: () = assert!(1 << WINDOW_LOG >= DICTIONARY + PAGE);
// reason: an array's versions are bits of a u32, and its offsets fit a u8.
const _: () = assert!(SEGMENT == u32::BITS);
// reason: an array page's offsets and decoded length are u16.
const _: () = assert!(ARRAY_PAGE <= 1 << u16::BITS);

/// A zstd 1.5.7 decoder dictionary prepared from a Keys dictionary of `dictionary` bytes: its
/// copy and the entropy tables built from it, which every reader of a region binding it shares
/// (measured by `paged_contexts_fit_their_charges`).
pub(crate) fn prepared_bytes(dictionary: u64) -> u64 {
    match dictionary {
        0 => 0,
        bytes => bytes + DICTIONARY_TABLES,
    }
}
/// The decoder dictionary prepared from a Keys dictionary's checked `bytes`; zstd refuses
/// entropy tables it cannot load, which damage the file as a refused page does.
fn prepare(bytes: &[u8]) -> Result<zstd::zstd_safe::DDict<'static>, StoreError> {
    crate::probe::count(crate::probe::Site::DictionaryPrepared, 1);
    let tables = zstd::zstd_safe::DDict::try_create(bytes);
    let Some(prepared) = tables else { return Err(StoreError::MalformedPage) };
    Ok(prepared)
}

/// Rows one key- or block-order read returns at most.
pub(crate) const ROWS: usize = 1024;
/// One `PageIndex` row: frame offset in Pages, compressed and decoded lengths, CRC32C, first and
/// last block offset, part, owning fenced page, the end of the page's fence in the fences and
/// the ordinal of the first entry starting on the page (its owner's on an unfenced page).
const ROW: usize = 8 + 4 + 4 + 4 + 4 + 4 + 1 + 4 + 4 + 4;
/// One `ArrayIndex` row: stored and decoded length, CRC32C, segment and first slot.
const ARRAY_ROW: usize = 4 + 2 + 4 + 4 + 4;
/// The part tag bit of a page stored as its decoded bytes.
const RAW: u8 = 0x80;

// reason: zstd trains from at least 5 samples, and every sampled page holds at most PAGE bytes.
const _: () = assert!(DICTIONARY_FROM / PAGE >= 5);
const _: () = assert!(DICTIONARY_FROM <= SAMPLE && DICTIONARY == SAMPLE / SAMPLES_PER_BYTE);
// reason: run table offsets are u16.
const _: () = assert!(PAGE <= 1 << u16::BITS);

/// What a page holds.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Part {
    /// Whole entries after a run table: `u16 count, count x u16 offset`.
    Runs,
    /// The first page of one long entry's header.
    Header,
    /// A later page of the same header.
    More,
    /// One long entry's value bytes, PAGE on every page but the entry's last.
    Values,
}

impl Part {
    fn tag(self) -> u8 {
        match self {
            Self::Runs => 0,
            Self::Header => 1,
            Self::More => 2,
            Self::Values => 3,
        }
    }

    /// The part and whether the page is stored raw.
    fn of(tag: u8) -> Result<(Self, bool), StoreError> {
        let part = match tag & !RAW {
            0 => Self::Runs,
            1 => Self::Header,
            2 => Self::More,
            3 => Self::Values,
            _ => return Err(StoreError::MalformedPage),
        };
        if tag & RAW != 0 && part != Self::Runs {
            return Err(StoreError::MalformedPage);
        }
        Ok((part, tag & RAW != 0))
    }

    fn fenced(self) -> bool {
        matches!(self, Self::Runs | Self::Header)
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Decode, Encode)]
pub(crate) struct Counts {
    /// Versions, inline and in arrays.
    pub rows: u64,
    /// Keys entries.
    pub runs: u64,
    /// Keys pages.
    pub pages: u64,
    pub arrays: u64,
    pub array_pages: u64,
}

/// Exact maxima: one key, one value, and one long run's header bytes.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Decode, Encode)]
pub(crate) struct Maxima {
    pub key: u32,
    pub value: u32,
    pub header: u64,
}

pub(crate) const PAGES: usize = 0;
pub(crate) const INDEX: usize = 1;
pub(crate) const ARRAYS: usize = 2;
pub(crate) const ARRAY_INDEX: usize = 3;
/// The sections of a paged region.
const SECTIONS: usize = ARRAY_INDEX + 1;

/// A paged region as its directory descriptor declares it: the payload kind its key's role
/// names, the domain, counts, maxima, the (length, CRC32C) of the file's Keys dictionary its Keys
/// pages decode with, (0, 0) for none, and the (length, CRC32C) of Pages, `PageIndex`, Array
/// pages and `ArrayIndex`, in that order from the region's base.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Descriptor {
    pub kind: PayloadKind,
    pub domain: Domain,
    pub counts: Counts,
    pub maxima: Maxima,
    pub dictionary: (u64, u32),
    pub sections: [(u64, u32); SECTIONS],
}

/// The segments a region over `domain` overlaps: those of [`SEGMENT`] blocks from block 0.
pub(crate) fn segments(domain: Domain) -> u32 {
    domain.last / SEGMENT - domain.first / SEGMENT + 1
}

/// The bytes a reader assembles for a header or value of `bytes`: one within a page is borrowed
/// from it.
fn assembled(bytes: u64) -> u64 {
    if bytes > wide(PAGE) { bytes } else { 0 }
}

impl Descriptor {
    pub(crate) fn encode_to(&self, out: &mut Vec<u8>) {
        self.domain.encode_to(out);
        self.counts.encode_to(out);
        self.maxima.encode_to(out);
        self.dictionary.encode_to(out);
        self.sections.encode_to(out);
    }

    /// The descriptor of a region whose key's role names `kind`.
    pub(crate) fn read(input: &mut &[u8], kind: PayloadKind) -> Result<Self, StoreError> {
        Ok(Self {
            kind,
            domain: Domain::decode(input)?,
            counts: Counts::decode(input)?,
            maxima: Maxima::decode(input)?,
            dictionary: <(u64, u32)>::decode(input)?,
            sections: <[(u64, u32); SECTIONS]>::decode(input)?,
        })
    }

    /// Checks the declaration of a region of `length` bytes.
    pub(crate) fn validate(&self, length: u64) -> Result<(), StoreError> {
        let Self { kind: _, domain, counts, maxima, dictionary, sections } = self;
        if domain.first > domain.last {
            return Err(StoreError::MalformedPage);
        }
        let mut end = 0_u64;
        for section in sections {
            end = add(end, section.0)?;
        }
        if end != length {
            return Err(StoreError::InvalidExtent);
        }
        if counts.rows == 0 {
            let declares_counts = *counts != Counts::default() || *maxima != Maxima::default();
            let declares_bytes = *dictionary != (0, 0) || *sections != [(0, 0); SECTIONS];
            if declares_counts || declares_bytes {
                return Err(StoreError::MalformedPage);
            }
            return Ok(());
        }
        let counted = counts.runs == 0 || counts.pages == 0 || counts.runs > counts.rows;
        let indexed = sections[PAGES].0 == 0
            || sections[INDEX].0 < counts.pages.saturating_mul(wide(ROW))
            || u32::try_from(sections[INDEX].0).is_err();
        let dictionary_ill =
            dictionary.0 > wide(DICTIONARY) || (dictionary.0 == 0 && dictionary.1 != 0);
        if counted || indexed || dictionary_ill {
            return Err(StoreError::MalformedPage);
        }
        let arrays = counts.arrays != 0;
        let array_mismatch =
            arrays != (counts.array_pages != 0) || arrays != (sections[ARRAYS].0 != 0);
        let array_range = counts.arrays < counts.array_pages || counts.arrays > counts.rows;
        let array_bytes = Some(sections[ARRAY_INDEX].0)
            != counts.array_pages.checked_mul(wide(ARRAY_ROW))
            || sections[ARRAYS].0 > counts.array_pages.saturating_mul(bound(wide(ARRAY_PAGE))?);
        if array_mismatch || array_range || array_bytes {
            return Err(StoreError::MalformedPage);
        }
        Ok(())
    }

    pub(crate) fn domain(&self) -> Domain {
        self.domain
    }

    /// The region-relative start of `section`.
    fn start(&self, section: usize) -> u64 {
        self.sections.iter().take(section).map(|section| section.0).sum()
    }

    /// Block offsets take two bytes in regions spanning at most 65,536 blocks, else four.
    fn block_width(&self) -> usize {
        if u16::try_from(self.domain.last - self.domain.first).is_ok() { 2 } else { 4 }
    }

    /// The workspace of a read that assembles a value: a row read's, and a value spanning
    /// pages, which it assembles from them.
    pub(crate) fn workspace(&self) -> Result<u64, StoreError> {
        add(self.row_workspace()?, assembled(u64::from(self.maxima.value)))
    }

    /// What the region's Keys dictionary holds, its bytes and its prepared form, which every
    /// region of the file binding it shares.
    pub(crate) fn dictionary_bytes(&self) -> Result<u64, StoreError> {
        add(shared_bytes(self.dictionary.0)?, prepared_bytes(self.dictionary.0))
    }

    /// The workspace of a read that copies a value into the row it fills, page by page: what its
    /// reader holds between reads and what decoding a missed page takes beside it.
    pub(crate) fn row_workspace(&self) -> Result<u64, StoreError> {
        add(self.held_workspace()?, self.decoding_workspace()?)
    }

    /// What a reader filling rows holds between reads: the `PageIndex`, `ArrayIndex` and decoder
    /// dictionary, shared with the store cache, a decoded page and its runs' headers, a long
    /// header, which a reader assembles from its pages, and with arrays, an entry's arrays, the
    /// `ArrayIndex` offsets, the last array page of each segment holding one, and a missed array
    /// page or an array's assembled value beside them.
    pub(crate) fn held_workspace(&self) -> Result<u64, StoreError> {
        let page = wide(PAGE);
        let runs = shared_bytes(
            self.counts.runs.min(page / RUN_BYTES).saturating_mul(wide(size_of::<Header>())),
        )?;
        let arrays = match self.counts.arrays {
            0 => 0,
            _ => add(
                add(
                    shared_bytes(self.sections[ARRAY_INDEX].0)?,
                    self.counts.array_pages.saturating_mul(8),
                )?,
                add(
                    (self.counts.array_pages.min(u64::from(segments(self.domain))) + 1)
                        .saturating_mul(wide(ARRAY_PAGE)),
                    u64::from(segments(self.domain)).saturating_mul(wide(
                        size_of::<Array>() + size_of::<Option<(usize, Arc<[u8]>)>>(),
                    )),
                )?,
            )?,
        };
        add(
            add(prepared_bytes(self.dictionary.0), shared_bytes(self.sections[INDEX].0)?)?,
            add(add(add(page, runs)?, arrays)?, assembled(self.maxima.header))?,
        )
    }

    /// What a reader takes only while it opens or decodes a missed page, which one [`Decoding`]
    /// lent to its readers in turn serves once for all of them: the Keys dictionary's bytes,
    /// while its decoder dictionary is prepared, the decompression context, a missed page's
    /// stored and decoded bytes, and with arrays a missed array page's.
    pub(crate) fn decoding_workspace(&self) -> Result<u64, StoreError> {
        let arrays = match self.counts.arrays {
            0 => 0,
            _ => frame_bytes(wide(ARRAY_PAGE))?,
        };
        add(
            add(shared_bytes(self.dictionary.0)?, frame_bytes(wide(PAGE))?)?,
            add(wide(crate::file::raw::DECODE_BYTES), arrays)?,
        )
    }
}

/// What one `PageIndex` row records of a page: its frame and kind, its versions' block span,
/// its owner and its first entry.
#[derive(Debug, Clone, Copy)]
pub(crate) struct PageRow {
    pub part: Part,
    pub raw: bool,
    pub at: u64,
    pub len: u32,
    pub decoded: u32,
    pub crc: u32,
    /// The block offset of the page's first version.
    pub first: u32,
    /// The block offset of the page's last version.
    pub last: u32,
    /// The page that starts the run this page belongs to.
    pub owner: u32,
    /// Where the fence of the page's first key ends in the fences.
    pub fence_end: u32,
    /// The ordinal of the first entry starting on the page, or of the entry owning it.
    pub ordinal: u32,
}

/// What one `ArrayIndex` row records of an Array page: its frame and its first array's place.
#[derive(Debug, Clone, Copy)]
pub(crate) struct ArrayPageRow {
    /// The page's stored length.
    pub len: u32,
    /// The page's decoded length.
    pub decoded: u16,
    /// The CRC32C of the page's decoded bytes.
    pub crc: u32,
    /// The segment of the page's first array.
    pub segment: u32,
    /// The slot of the page's first array in its segment.
    pub first: u32,
}

/// A region's `PageIndex`, read from its checked bytes: fixed-width rows, the fences, then the
/// region's last key, which bounds the fences above, so a key past it reaches no page.
#[derive(Debug, Clone)]
pub(crate) struct PageIndex {
    first: u32,
    count: usize,
    bytes: Arc<[u8]>,
}

impl PageIndex {
    pub(crate) fn len(&self) -> usize {
        self.count
    }

    /// The region's last key, after the fence of the last page.
    pub(crate) fn last(&self) -> &[u8] {
        let start = match self.count.checked_sub(1) {
            Some(page) => self.count * ROW + self.fence_end(page),
            None => 0,
        };
        self.bytes.get(start..).expect("the last key lies inside the index")
    }

    fn row(&self, page: usize) -> &[u8] {
        self.bytes.get(page * ROW..(page + 1) * ROW).expect("the page row lies inside the index")
    }

    fn word(&self, page: usize, at: usize) -> u32 {
        u32::from_le_bytes(chunk(self.row(page), at))
    }

    fn at(&self, page: usize) -> u64 {
        u64::from_le_bytes(chunk(self.row(page), 0))
    }

    fn tag(&self, page: usize) -> u8 {
        let [tag] = chunk(self.row(page), 28);
        tag
    }

    fn len_of(&self, page: usize) -> u32 {
        self.word(page, 8)
    }

    fn decoded(&self, page: usize) -> u32 {
        self.word(page, 12)
    }

    fn crc(&self, page: usize) -> u32 {
        self.word(page, 16)
    }

    pub(crate) fn part(&self, page: usize) -> Part {
        // reason: parsing checked every part tag.
        Part::of(self.tag(page)).expect("parsing checked every part tag").0
    }

    /// Whether page `page` is stored as its decoded bytes.
    fn raw(&self, page: usize) -> bool {
        self.tag(page) & RAW != 0
    }

    /// How page `page`'s frame is stored: as its decoded bytes, or compressed with the Keys
    /// dictionary.
    fn coding(&self, page: usize) -> Coding {
        if self.raw(page) { Coding::Raw } else { Coding::Keyed }
    }

    /// The ordinal of the first entry starting on page `page`, or of the entry owning it.
    pub(crate) fn ordinal(&self, page: usize) -> u32 {
        self.word(page, 37)
    }

    fn owner(&self, page: usize) -> usize {
        widen(self.word(page, 29))
    }

    fn fence_end(&self, page: usize) -> usize {
        widen(self.word(page, 33))
    }

    /// The first key starting on page `page`; none on a long run's later header or value pages.
    pub(crate) fn fence(&self, page: usize) -> Option<&[u8]> {
        if self.part(page).fenced() { Some(self.owned_fence(page)) } else { None }
    }

    fn owned_fence(&self, page: usize) -> &[u8] {
        let owner = self.owner(page);
        let start = match owner.checked_sub(1) {
            Some(previous) => self.fence_end(previous),
            None => 0,
        };
        let end = self.fence_end(owner);
        self.bytes
            .get(self.count * ROW + start..self.count * ROW + end)
            .expect("a fence lies inside the index")
    }

    /// The first and last block of the versions on page `page`.
    pub(crate) fn blocks(&self, page: usize) -> (u32, u32) {
        (self.first + self.word(page, 20), self.first + self.word(page, 24))
    }

    /// One row of the `PageIndex` encoding the writer emits.
    fn encode_row(out: &mut Vec<u8>, page: &PageRow) {
        out.extend(page.at.to_le_bytes());
        out.extend(page.len.to_le_bytes());
        out.extend(page.decoded.to_le_bytes());
        out.extend(page.crc.to_le_bytes());
        out.extend(page.first.to_le_bytes());
        out.extend(page.last.to_le_bytes());
        out.push(page.part.tag() | if page.raw { RAW } else { 0 });
        out.extend(page.owner.to_le_bytes());
        out.extend(page.fence_end.to_le_bytes());
        out.extend(page.ordinal.to_le_bytes());
    }

    /// The `PageIndex` of the region `descriptor` declares, from bytes [`PageIndex::check`]
    /// accepted.
    fn checked(bytes: Arc<[u8]>, descriptor: &Descriptor) -> Result<Self, StoreError> {
        Ok(Self { first: descriptor.domain.first, count: size(descriptor.counts.pages)?, bytes })
    }

    /// Checks the frame, which starts at offset `at`, and the block span of page `page`, and
    /// returns its part.
    fn check_row(&self, page: usize, at: u64, span: u32) -> Result<Part, StoreError> {
        let (part, raw) = Part::of(self.tag(page))?;
        let decoded = self.decoded(page);
        let (min, max) = (self.word(page, 20), self.word(page, 24));
        let frame_bad = self.at(page) != at || decoded == 0 || widen(decoded) > PAGE;
        let length_bad = u64::from(self.len_of(page)) > bound(u64::from(decoded))?
            || (raw && self.len_of(page) != decoded);
        let blocks_bad = min > max || max > span;
        if frame_bad || length_bad || blocks_bad {
            return Err(StoreError::MalformedPage);
        }
        Ok(part)
    }

    /// Checks the ordinal of page `page` of part `part` against the fenced page `last_fence` and
    /// the header page `header` before it, in a region of `runs` entries, and returns the page
    /// that must own it.
    fn check_ordinal(
        &self,
        page: usize,
        part: Part,
        header: usize,
        last_fence: Option<usize>,
        runs: u64,
    ) -> Result<usize, StoreError> {
        let owner = match part {
            Part::Runs | Part::Header => page,
            Part::More => header,
            // reason: a value page's owner is its run's header, after the values; the
            // header's own row checks it below.
            Part::Values => self.owner(page),
        };
        let ordinal = self.ordinal(page);
        let ordered = match part {
            Part::Runs | Part::Header => match last_fence {
                Some(last) => ordinal > self.ordinal(last),
                None => ordinal == 0,
            },
            Part::More => ordinal == self.ordinal(header),
            // reason: a value page's ordinal is its run's, checked from the header below.
            Part::Values => true,
        };
        if !ordered || u64::from(ordinal) >= runs {
            return Err(StoreError::MalformedPage);
        }
        Ok(owner)
    }

    /// Checks the `PageIndex` bytes of the region `descriptor` declares.
    fn check(bytes: Arc<[u8]>, descriptor: &Descriptor) -> Result<Self, StoreError> {
        crate::probe::count(crate::probe::Site::IndexChecked, 1);
        let index = Self::checked(bytes, descriptor)?;
        let count = index.count;
        let fences = index.bytes.len() - count * ROW;
        let span = descriptor.domain.last - descriptor.domain.first;
        let mut at = 0_u64;
        let mut previous: Option<Part> = None;
        let mut short_values = false;
        let mut header = 0;
        let mut fence_end = 0;
        let mut last_fence: Option<usize> = None;
        for page in 0..count {
            let part = index.check_row(page, at, span)?;
            let follows = match part {
                Part::Runs => previous != Some(Part::Values),
                Part::Header => true,
                Part::More => match previous {
                    Some(Part::Header | Part::More) => true,
                    Some(Part::Runs | Part::Values) | None => false,
                },
                Part::Values => previous != Some(Part::Values) || !short_values,
            };
            if !follows {
                return Err(StoreError::InvalidOrder);
            }
            short_values = part == Part::Values && widen(index.decoded(page)) != PAGE;
            let owner =
                index.check_ordinal(page, part, header, last_fence, descriptor.counts.runs)?;
            if part.fenced() {
                header = page;
                let end = index.fence_end(page);
                if end < fence_end || end > fences || end - fence_end > widen(descriptor.maxima.key)
                {
                    return Err(StoreError::MalformedPage);
                }
                let fence = index
                    .bytes
                    .get(count * ROW + fence_end..count * ROW + end)
                    .expect("the checked fence lies inside the index");
                if let Some(last) = last_fence
                    && *index.owned_fence(last) >= *fence
                {
                    return Err(StoreError::InvalidOrder);
                }
                fence_end = end;
                last_fence = Some(page);
                if part == Part::Header {
                    index.check_values(page, index.ordinal(page))?;
                }
            } else if index.fence_end(page) != fence_end {
                return Err(StoreError::MalformedPage);
            }
            if index.owner(page) != owner {
                return Err(StoreError::MalformedPage);
            }
            at = add(at, u64::from(index.len_of(page)))?;
            previous = Some(part);
        }
        let fences_bad = fence_end > fences || fences - fence_end > widen(descriptor.maxima.key);
        if fences_bad || at != descriptor.sections[PAGES].0 || previous == Some(Part::Values) {
            return Err(StoreError::InvalidExtent);
        }
        if last_fence.is_some_and(|last| index.owned_fence(last) > index.last()) {
            return Err(StoreError::MalformedPage);
        }
        Ok(index)
    }

    /// Checks that the value pages before header page `page` are its own, with its ordinal.
    fn check_values(&self, page: usize, ordinal: u32) -> Result<(), StoreError> {
        let mut values = page;
        while let Some(before) = values.checked_sub(1)
            && self.tag(before) == Part::Values.tag()
        {
            if self.owner(before) != page {
                return Err(StoreError::MalformedPage);
            }
            if self.ordinal(before) != ordinal {
                return Err(StoreError::MalformedPage);
            }
            values = before;
        }
        Ok(())
    }

    /// The first page's fence and the region's last key: every key of the region is between
    /// them; `None` for a region with no row.
    pub(crate) fn fences(&self) -> Option<(&[u8], &[u8])> {
        if self.count != 0 { Some((self.owned_fence(0), self.last())) } else { None }
    }

    /// Whether the fences place `key` on no page: before the first page's fence or past the
    /// region's last key.
    pub(crate) fn excludes(&self, key: &[u8]) -> bool {
        self.count == 0 || key > self.last() || key < self.owned_fence(0)
    }

    /// The first fenced page: the first, unless it holds the values of a long run.
    fn first_fenced(&self) -> usize {
        match self.part(0) {
            Part::Values => self.owner(0),
            Part::Runs | Part::Header | Part::More => 0,
        }
    }

    /// The fenced page owning the last page whose owner's fence is at or before `key`.
    fn seek(&self, key: &[u8]) -> Option<usize> {
        partition(self.count, |page| self.owned_fence(page) <= key)
            .checked_sub(1)
            .map(|page| self.owner(page))
    }

    /// The first fenced page after `page`'s run.
    fn next_fenced(&self, page: usize) -> Option<usize> {
        let mut next = page + 1;
        while next < self.count {
            match self.part(next) {
                Part::Runs => return Some(next),
                Part::Values | Part::Header => return Some(self.owner(next)),
                Part::More => next += 1,
            }
        }
        None
    }
}

/// A share of one decoded page.
#[derive(Debug)]
pub(crate) struct Share {
    pub page: Arc<[u8]>,
    pub range: core::ops::Range<usize>,
}

/// Bytes a run or value borrows from a decoded page, or owns when it spans pages.
#[derive(Debug, Clone)]
enum Held {
    Page { page: Arc<[u8]>, range: core::ops::Range<usize> },
    Owned(Vec<u8>),
}

impl Held {
    /// The decoded bytes this holds a share of or owns.
    fn len(&self) -> usize {
        match self {
            Self::Page { page, range: _ } => page.len(),
            Self::Owned(bytes) => bytes.capacity(),
        }
    }

    fn bytes(&self) -> &[u8] {
        match self {
            Self::Page { page, range } => {
                page.get(range.clone()).expect("a share lies inside its decoded page")
            }
            Self::Owned(bytes) => bytes,
        }
    }
}

/// A selected value's decoded bytes, either lent by a page or assembled once.
pub(crate) struct WalkedBytes {
    bytes: Held,
    hashed: bool,
}

impl WalkedBytes {
    /// The same positioned value on every read.
    pub(crate) fn value(&self) -> shukuzo_core::merkle::StorageBytes<&[u8]> {
        shukuzo_core::merkle::StorageBytes { hashed: self.hashed, bytes: self.bytes.bytes() }
    }

    /// Hands the assembled bytes to an owned caller, copying only a borrowed payload.
    pub(crate) fn into_value(self) -> shukuzo_core::merkle::StorageBytes<Vec<u8>> {
        match self.bytes {
            Held::Owned(bytes) => shukuzo_core::merkle::StorageBytes { hashed: self.hashed, bytes },
            Held::Page { page: _, range: _ } => self.value().into_owned(),
        }
    }
}

/// The stored value of a native payload of `kind` under `key` at `block`: a tag (1 plain, 2
/// hashed) and bytes, or none for a deletion. A storage, Merkle or Index value keeps its tag and
/// drops its length; a body keeps its state version's tag (1 V0, 2 V1) and its encoded
/// extrinsics; a header with its tagged justifications is one plain value. Checks the row
/// against its kind as the payload kinds define it: a Merkle key is a canonical entry, an Index
/// value is present-empty, a header or body row's key is its block and a body is one encoded
/// extrinsic sequence.
pub(crate) fn stored<'payload>(
    kind: PayloadKind,
    key: &[u8],
    block: u32,
    payload: &'payload [u8],
) -> Result<Option<(u8, &'payload [u8])>, StoreError> {
    match kind {
        PayloadKind::Storage | PayloadKind::Merkle | PayloadKind::Index => {
            if kind == PayloadKind::Merkle && shukuzo_core::merkle::Entry::of(key).bytes() != key {
                return Err(StoreError::MalformedPage);
            }
            let value = crate::file::storage(payload)?;
            if kind == PayloadKind::Index
                && value.is_some_and(|shukuzo_core::merkle::StorageBytes { hashed, bytes }| {
                    hashed || !bytes.is_empty()
                })
            {
                return Err(StoreError::InvalidTag);
            }
            Ok(value.map(|shukuzo_core::merkle::StorageBytes { hashed, bytes }| {
                (1 + u8::from(hashed), bytes)
            }))
        }
        PayloadKind::Extrinsic => {
            if key != block.to_be_bytes() {
                return Err(StoreError::MalformedPage);
            }
            for extrinsic in crate::file::extrinsics(key, payload)? {
                let _ = extrinsic?;
            }
            let Some((&tag, rest)) = payload.split_first() else {
                return Err(StoreError::MalformedPage);
            };
            Ok(Some((tag, rest)))
        }
        PayloadKind::Block => {
            if key != block.to_be_bytes() {
                return Err(StoreError::MalformedPage);
            }
            let _ = crate::file::block_payload(payload)?;
            Ok(Some((1, payload)))
        }
    }
}

/// Appends the native payload of `kind` an empty stored value stands for.
fn empty(kind: PayloadKind, out: &mut Vec<u8>) -> Result<(), StoreError> {
    match kind {
        PayloadKind::Storage | PayloadKind::Merkle | PayloadKind::Index => {
            out.push(0);
            Ok(())
        }
        PayloadKind::Block | PayloadKind::Extrinsic => Err(StoreError::InvalidTag),
    }
}

/// Appends what precedes the bytes of a stored value of `kind` with `tag` and `len` bytes after
/// it in its native payload.
fn head(kind: PayloadKind, tag: u8, len: usize, out: &mut Vec<u8>) -> Result<(), StoreError> {
    match (kind, tag) {
        (PayloadKind::Storage | PayloadKind::Merkle | PayloadKind::Index, 1 | 2) => {
            out.push(tag);
            out.extend(crate::file::raw::length(len)?.to_le_bytes());
        }
        (PayloadKind::Extrinsic, 1 | 2) => out.push(tag),
        (PayloadKind::Block, 1) => {}
        (_, _) => return Err(StoreError::InvalidTag),
    }
    Ok(())
}

/// The native payload length of a stored value of `len` bytes, its tag included, in a region of
/// `kind`.
pub(crate) fn native_len(kind: PayloadKind, len: u64) -> u64 {
    match (kind, len) {
        (PayloadKind::Block, len) => len.saturating_sub(1),
        (PayloadKind::Extrinsic, len) => len,
        (_, 0) => 1,
        (PayloadKind::Storage | PayloadKind::Merkle | PayloadKind::Index, len) => len + 4,
    }
}

/// Where a run's values are: inline after its header on its page, or from a first value page.
#[derive(Debug, Clone, Copy)]
enum Values {
    Inline(usize),
    Paged(u32),
}

/// A position in a region's walk, which a key index place names: a page and a run of its table.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct At {
    pub page: u32,
    pub run: u32,
}

/// One array a Keys entry names: its segment, its slot among the segment's arrays, and its
/// first and last block offset in the segment, 0 and 31 for a full array.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Place {
    pub segment: u32,
    pub slot: u32,
    pub first: u8,
    pub last: u8,
    pub full: bool,
}

/// A parsed and checked Keys entry header, the positions of its parts in its bytes:
/// `Compact(key length), key, u8 flags`; with flags bit 0, a bitmap of the region's segments and
/// per set bit `Compact(slot << 1 | partial)`, a partial array adding `u8 first, u8 last`
/// offsets; then the inline run: `Compact(versions)`, and unless it is empty, `u8 end width (4 or
/// 8), versions x block offset (the region's width), versions x value end`. A Runs page keeps
/// one per run beside its decoded bytes, so positions are 32-bit: [`Header::parse`] refuses bytes
/// past them.
#[derive(Debug, Clone, Copy, Default)]
pub(crate) struct Header {
    key: (u32, u32),
    /// Where the bitmap starts and how many arrays follow it.
    arrays: Option<(u32, u32)>,
    count: u32,
    blocks: u32,
    block_width: u8,
    end_width: u8,
}

fn uint(bytes: &[u8], at: usize, width: usize) -> u64 {
    let window = bytes.get(at..at + width).expect("a checked version lies inside its entry");
    // reason: folding the few bytes in place costs less than copying them into a word.
    window.iter().rev().fold(0, |value, byte| (value << 8_u32) | u64::from(*byte))
}

/// How many bytes of `bytes` the unread rest `input` leaves behind, as the 32-bit position of
/// `input` that [`Header::parse`] keeps.
fn consumed(bytes: &[u8], input: &[u8]) -> u32 {
    narrow(bytes.len() - input.len())
}

/// The next byte of `input`.
fn take_byte(input: &mut &[u8]) -> Result<u8, StoreError> {
    let &[byte] = field(input, 1)? else { return Err(StoreError::UnexpectedEnd) };
    Ok(byte)
}

/// The first and last block of the array of the segment starting at block `start`, whose entry
/// word is `word`, with the offsets that follow a partial array's word in `input`.
fn array_window(input: &mut &[u8], word: u64, start: u32) -> Result<(u32, u32), StoreError> {
    if word & 1 == 0 {
        return Ok((start, start + (SEGMENT - 1)));
    }
    let (first, last) = (take_byte(input)?, take_byte(input)?);
    if first > last || u32::from(last) >= SEGMENT {
        return Err(StoreError::MalformedPage);
    }
    Ok((start + u32::from(first), start + u32::from(last)))
}

/// The first block of segment `segment` of a region over `domain`.
fn segment_start(domain: Domain, segment: u32) -> u32 {
    (domain.first / SEGMENT + segment) * SEGMENT
}

/// Whether bit `segment` of `bitmap` is set.
fn bit(bitmap: &[u8], segment: u32) -> bool {
    let byte = bitmap.get(widen(segment / 8)).expect("the bitmap holds the segment");
    (byte.unbounded_shr(segment % 8) & 1) != 0
}

impl Header {
    /// Parses the header at `at` in `bytes` and checks its arrays and versions against the
    /// region.
    fn parse(bytes: &[u8], at: usize, descriptor: &Descriptor) -> Result<Self, StoreError> {
        // Every position below is within `bytes`, so one length check keeps them 32-bit.
        if u32::try_from(bytes.len()).is_err() {
            return Err(StoreError::MalformedPage);
        }
        let Some(mut input) = bytes.get(at..) else { return Err(StoreError::MalformedPage) };
        let length = size(read_compact(&mut input)?)?;
        if length > widen(descriptor.maxima.key) {
            return Err(StoreError::MalformedPage);
        }
        let key = consumed(bytes, input);
        let _ = field(&mut input, length)?;
        let flags = take_byte(&mut input)?;
        if flags & !1 != 0 {
            return Err(StoreError::InvalidTag);
        }
        let domain = descriptor.domain;
        let segments = segments(domain);
        let arrays = match flags {
            0 => None,
            _ => {
                let bitmap_at = consumed(bytes, input);
                let bitmap = field(&mut input, widen(segments.div_ceil(8)))?;
                if (segments..narrow(bitmap.len()) * 8).any(|past| bit(bitmap, past)) {
                    return Err(StoreError::InvalidExtent);
                }
                let mut count = 0;
                for segment in (0..segments).filter(|&segment| bit(bitmap, segment)) {
                    let word = read_compact(&mut input)?;
                    let start = segment_start(domain, segment);
                    let (first, last) = array_window(&mut input, word, start)?;
                    if u32::try_from(word >> 1_u32).is_err()
                        || first < domain.first
                        || last > domain.last
                    {
                        return Err(StoreError::MalformedPage);
                    }
                    count += 1;
                }
                if count == 0 {
                    return Err(StoreError::InvalidTag);
                }
                Some((bitmap_at, count))
            }
        };
        let count = size(read_compact(&mut input)?)?;
        let block_width = descriptor.block_width();
        let mut header = Self {
            key: (key, key + narrow(length)),
            arrays,
            count: 0,
            blocks: consumed(bytes, input),
            block_width: u8::try_from(block_width).expect("a block width is two or four"),
            end_width: 4,
        };
        if count == 0 {
            if arrays.is_none() {
                return Err(StoreError::MalformedPage);
            }
            return Ok(header);
        }
        header.read_versions(bytes, &mut input, count, descriptor)?;
        Ok(header)
    }

    /// Reads the `count` inline versions at `input`, the unread rest of the entry `bytes`, into
    /// the header and checks them against the region.
    fn read_versions(
        &mut self,
        bytes: &[u8],
        input: &mut &[u8],
        count: usize,
        descriptor: &Descriptor,
    ) -> Result<(), StoreError> {
        let domain = descriptor.domain;
        let block_width = descriptor.block_width();
        let end_width = usize::from(take_byte(input)?);
        self.blocks = consumed(bytes, input);
        let versions_len = count.checked_mul(block_width + end_width);
        let Some(total) = versions_len else { return Err(StoreError::MalformedPage) };
        let encoded = field(input, total)?;
        if u64::try_from(count).is_ok_and(|count| count > descriptor.counts.rows) {
            return Err(StoreError::MalformedPage);
        }
        if !matches!(end_width, 4 | WIDE_END) {
            return Err(StoreError::MalformedPage);
        }
        // reason: the versions' bytes are within `bytes`, so their count is 32-bit.
        self.count = narrow(count);
        self.end_width = u8::try_from(end_width).expect("the end width is four or eight");
        let span = domain.last - domain.first;
        let mut last_block = None;
        let mut last_end = 0;
        for version in 0..count {
            let block = uint(encoded, block_width * version, block_width);
            let end = uint(encoded, block_width * count + end_width * version, end_width);
            let block_bad = block > u64::from(span) || last_block.is_some_and(|last| last >= block);
            let end_bad = end < last_end || end - last_end > u64::from(descriptor.maxima.value);
            if block_bad || end_bad {
                return Err(StoreError::MalformedPage);
            }
            if let Some((bitmap, _)) = self.arrays {
                let bitmap = bytes.get(widen(bitmap)..).expect("the bitmap lies inside the entry");
                let offset = u32::try_from(block).expect("a checked block offset fits u32");
                if bit(bitmap, (domain.first + offset) / SEGMENT - domain.first / SEGMENT) {
                    return Err(StoreError::MalformedPage);
                }
            }
            last_block = Some(block);
            last_end = end;
        }
        if (end_width == WIDE_END) != (last_end > u64::from(u32::MAX)) {
            return Err(StoreError::MalformedPage);
        }
        Ok(())
    }

    /// Where the key is in the header's bytes.
    fn key(&self) -> core::ops::Range<usize> {
        widen(self.key.0)..widen(self.key.1)
    }

    /// The key in the entry's `bytes`.
    fn key_in<'bytes>(&self, bytes: &'bytes [u8]) -> &'bytes [u8] {
        bytes.get(self.key()).expect("a checked run's key lies inside its page")
    }

    /// The inline run's versions.
    fn count(&self) -> usize {
        widen(self.count)
    }

    /// Where the header ends in its bytes.
    fn after(&self) -> usize {
        self.ends() + usize::from(self.end_width) * self.count()
    }

    /// Where the inline run's value ends start.
    fn ends(&self) -> usize {
        widen(self.blocks) + usize::from(self.block_width) * self.count()
    }

    /// The arrays the entry names, in segment order and unresolved, from its checked bytes.
    fn arrays(&self, bytes: &[u8], domain: Domain) -> Vec<Array> {
        let Some((bitmap_at, count)) = self.arrays else { return Vec::new() };
        let (bitmap_at, count) = (widen(bitmap_at), widen(count));
        let segments = segments(domain);
        let bitmap_end = bitmap_at + widen(segments.div_ceil(8));
        let bitmap = bytes.get(bitmap_at..bitmap_end).expect("the checked entry holds its bitmap");
        let mut input = bytes.get(bitmap_end..).expect("the checked entry holds its arrays");
        let mut arrays = Vec::with_capacity(count);
        for segment in (0..segments).filter(|&segment| bit(bitmap, segment)) {
            // reason: parsing checked every array word and its offsets.
            let word = read_compact(&mut input).expect("parsing checked every array word");
            let (first, last) = match word & 1 {
                0 => (0, u8::try_from(SEGMENT - 1).expect("a segment's last offset fits u8")),
                _ => {
                    let (offsets, rest) =
                        input.split_at_checked(2).expect("parsing checked the array offsets");
                    input = rest;
                    let [first, last] = chunk(offsets, 0);
                    (first, last)
                }
            };
            arrays.push(Array {
                place: Place {
                    segment,
                    slot: u32::try_from(word >> 1_u32).expect("parsing checked the array slot"),
                    first,
                    last,
                    full: word & 1 == 0,
                },
                resolved: None,
            });
        }
        arrays
    }

    fn block(&self, bytes: &[u8], version: usize) -> u32 {
        let width = usize::from(self.block_width);
        let block = uint(bytes, widen(self.blocks) + width * version, width);
        u32::try_from(block).expect("a checked block offset fits u32")
    }

    fn end(&self, bytes: &[u8], version: usize) -> u64 {
        let width = usize::from(self.end_width);
        uint(bytes, self.ends() + width * version, width)
    }

    fn start(&self, bytes: &[u8], version: usize) -> u64 {
        match version.checked_sub(1) {
            Some(previous) => self.end(bytes, previous),
            None => 0,
        }
    }

    /// The inline run's value bytes.
    fn values(&self, bytes: &[u8]) -> u64 {
        match self.count().checked_sub(1) {
            Some(last) => self.end(bytes, last),
            None => 0,
        }
    }

    /// The latest inline version at or before block offset `offset`.
    fn latest(&self, bytes: &[u8], offset: u32) -> Option<usize> {
        partition(self.count(), |version| self.block(bytes, version) <= offset).checked_sub(1)
    }

    /// The first inline version at or after block offset `offset`.
    fn from(&self, bytes: &[u8], offset: u32) -> usize {
        partition(self.count(), |version| {
            crate::probe::count(crate::probe::Site::KeyVersionWalked, 1);
            self.block(bytes, version) < offset
        })
    }
}

/// The first index below `len` at which `before` fails, `before` holding on a prefix of the
/// indices: a binary search.
fn partition(len: usize, before: impl Fn(usize) -> bool) -> usize {
    let (mut low, mut high) = (0, len);
    while low < high {
        let middle = low + (high - low) / 2;
        if before(middle) {
            low = middle + 1;
        } else {
            high = middle;
        }
    }
    low
}

/// A Runs page's run count.
fn table(page: &[u8]) -> Result<usize, StoreError> {
    let Some(&[low, high]) = page.first_chunk::<2>() else { return Err(StoreError::MalformedPage) };
    let count = usize::from(u16::from_le_bytes([low, high]));
    if count == 0 || page.len() < 2 + 2 * count {
        return Err(StoreError::MalformedPage);
    }
    Ok(count)
}

fn offset(page: &[u8], run: usize) -> usize {
    usize::from(u16::from_le_bytes(chunk(page, 2 + 2 * run)))
}

/// The end of run `run`'s extent in a Runs page of `count` runs: the next run's offset, or the
/// page's end.
fn extent(page: &[u8], run: usize, count: usize) -> usize {
    if run + 1 < count { offset(page, run + 1) } else { page.len() }
}

/// The refusal of an array slot past its page.
fn slot_error() -> StoreError {
    StoreError::InvalidExtent
}

/// A key index place naming no run of its region: the index holds another region's places. The
/// region's bytes are not at fault.
fn misplaced() -> StoreError {
    StoreError::RecordMismatch
}

/// An array's bytes: `u8 tag | full << 4`, a `u32` block bitmap unless all [`SEGMENT`] blocks
/// are present, `Compact(value length), Compact(low), Compact(width)`, the first version's value,
/// then `width` bytes per later version replacing the value's bytes from `low`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Layout {
    pub tag: u8,
    pub bitmap: u32,
    pub len: u32,
    pub low: u32,
    pub width: u32,
    /// Where the first version's value starts in the array.
    pub head: usize,
}

impl Layout {
    /// Parses the array `bytes` that `place` names, and checks it fills them exactly.
    pub(crate) fn parse(bytes: &[u8], place: Place) -> Result<Self, StoreError> {
        let mut input = bytes;
        let flags = take_byte(&mut input)?;
        let (tag, full) = (flags & 0x0F, flags >> 4_u32);
        if !matches!(tag, 1 | 2) || full > 1 || (full == 1) != place.full {
            return Err(StoreError::InvalidTag);
        }
        let bitmap = match full {
            1 => u32::MAX,
            _ => crate::file::raw::u32le(&mut input)?,
        };
        if bitmap == 0
            || bitmap.trailing_zeros() != u32::from(place.first)
            || SEGMENT - 1 - bitmap.leading_zeros() != u32::from(place.last)
        {
            return Err(StoreError::MalformedPage);
        }
        let len = window_word(&mut input)?;
        let low = window_word(&mut input)?;
        let width = window_word(&mut input)?;
        let head = bytes.len() - input.len();
        let later = u64::from(bitmap.count_ones() - 1) * u64::from(width);
        if u64::from(low) + u64::from(width) > u64::from(len)
            || wide(head) + u64::from(len) + later != wide(bytes.len())
        {
            return Err(StoreError::InvalidExtent);
        }
        Ok(Self { tag, bitmap, len, low, width, head })
    }

    pub(crate) fn versions(&self) -> u32 {
        self.bitmap.count_ones()
    }

    /// The segment offset of version `index`.
    pub(crate) fn offset(&self, index: u32) -> u32 {
        let mut bits = self.bitmap;
        for _ in 0..index {
            bits &= bits - 1;
        }
        bits.trailing_zeros()
    }

    /// The latest version at or before segment offset `offset`.
    pub(crate) fn latest(&self, offset: u32) -> Option<u32> {
        let below = if offset >= SEGMENT - 1 {
            self.bitmap
        } else {
            self.bitmap & (1_u32.unbounded_shl(offset + 1) - 1)
        };
        below.count_ones().checked_sub(1)
    }

    /// Appends version `index`'s value bytes, without its tag, from the array `bytes`.
    pub(crate) fn value(&self, bytes: &[u8], index: u32, out: &mut Vec<u8>) {
        let (len, low, width) = (widen(self.len), widen(self.low), widen(self.width));
        let base =
            bytes.get(self.head..self.head + len).expect("a checked array holds its first value");
        match index.checked_sub(1) {
            None => out.extend_from_slice(base),
            Some(later) => {
                let window = self.head + len + widen(later) * width;
                let (before, rest) =
                    base.split_at_checked(low).expect("the window starts inside the value");
                let (_, after) =
                    rest.split_at_checked(width).expect("the window ends inside the value");
                out.extend_from_slice(before);
                out.extend_from_slice(
                    bytes.get(window..window + width).expect("a checked array holds its windows"),
                );
                out.extend_from_slice(after);
            }
        }
    }
}

/// A region's `ArrayIndex`, from its checked bytes: one row per array page and the pages'
/// offsets in Array pages, cumulative from their stored lengths. A clone shares both.
#[derive(Debug, Clone)]
pub(crate) struct ArrayIndex {
    bytes: Arc<[u8]>,
    offsets: Arc<[u64]>,
}

/// The next compact word of an array's header `input` as a `u32`.
fn window_word(input: &mut &[u8]) -> Result<u32, StoreError> {
    let Ok(word) = u32::try_from(read_compact(input)?) else {
        return Err(StoreError::InvalidExtent);
    };
    Ok(word)
}

/// The little-endian word at `at` of row `page` of `ArrayIndex` `bytes`.
fn array_word(bytes: &[u8], page: usize, at: usize) -> u32 {
    let row = bytes
        .get(page * ARRAY_ROW..(page + 1) * ARRAY_ROW)
        .expect("the array page row lies inside the index");
    u32::from_le_bytes(chunk(row, at))
}

impl ArrayIndex {
    /// Both shared allocations retained by a cached `ArrayIndex`.
    pub(crate) fn allocated(&self) -> usize {
        crate::cache::shared(self.bytes.len())
            .saturating_add(crate::cache::shared(size_of_val(&*self.offsets)))
    }

    fn word(&self, page: usize, at: usize) -> u32 {
        array_word(&self.bytes, page, at)
    }

    fn len_of(&self, page: usize) -> u32 {
        self.word(page, 0)
    }

    fn decoded(&self, page: usize) -> u32 {
        let row = self.bytes.get(page * ARRAY_ROW..).expect("the array page row lies inside");
        u32::from(u16::from_le_bytes(chunk(row, 4)))
    }

    fn crc(&self, page: usize) -> u32 {
        self.word(page, 6)
    }

    pub(crate) fn segment(&self, page: usize) -> u32 {
        self.word(page, 10)
    }

    pub(crate) fn first(&self, page: usize) -> u32 {
        self.word(page, 14)
    }

    pub(crate) fn len(&self) -> usize {
        self.offsets.len()
    }

    /// One row of the `ArrayIndex` encoding the writer emits.
    pub(crate) fn encode_row(out: &mut Vec<u8>, page: &ArrayPageRow) {
        let ArrayPageRow { len, decoded, crc, segment, first } = *page;
        out.extend(len.to_le_bytes());
        out.extend(decoded.to_le_bytes());
        out.extend(crc.to_le_bytes());
        out.extend(segment.to_le_bytes());
        out.extend(first.to_le_bytes());
    }

    /// The `ArrayIndex` of the region `descriptor` declares, refusing rows that do not tile Array
    /// pages, a page above [`ARRAY_PAGE`], a segment past the region's and slots that do not start
    /// at 0 and increase in each segment.
    fn parse(bytes: Arc<[u8]>, descriptor: &Descriptor) -> Result<Self, StoreError> {
        crate::probe::count(crate::probe::Site::ArrayIndexParsed, 1);
        let count = size(descriptor.counts.array_pages)?;
        let mut offsets: Arc<[u64]> = core::iter::repeat_n(0, count).collect();
        // reason: the offsets were just allocated and have one owner.
        let starts = Arc::get_mut(&mut offsets).expect("the offsets have one owner");
        let mut at = 0_u64;
        for (page, start) in starts.iter_mut().enumerate() {
            *start = at;
            at = add(at, u64::from(array_word(&bytes, page, 0)))?;
        }
        let index = Self { bytes, offsets };
        let segments = segments(descriptor.domain);
        for page in 0..count {
            let decoded = index.decoded(page);
            let (segment, first) = (index.segment(page), index.first(page));
            let follows = match page.checked_sub(1) {
                None => first == 0,
                Some(previous) => match index.segment(previous).cmp(&segment) {
                    core::cmp::Ordering::Less => first == 0,
                    core::cmp::Ordering::Equal => first > index.first(previous),
                    core::cmp::Ordering::Greater => false,
                },
            };
            let decoded_bad = decoded == 0 || widen(decoded) > ARRAY_PAGE;
            let length_bad = index.len_of(page) == 0
                || u64::from(index.len_of(page)) > bound(u64::from(decoded))?;
            let place_bad = segment >= segments || !follows;
            if decoded_bad || length_bad || place_bad {
                return Err(StoreError::MalformedPage);
            }
        }
        if at != descriptor.sections[ARRAYS].0 {
            return Err(StoreError::InvalidExtent);
        }
        Ok(index)
    }

    /// The array page holding `place`'s array: the last of its segment whose first slot is at or
    /// before its slot.
    fn page(&self, place: Place) -> Result<usize, StoreError> {
        let key = (place.segment, place.slot);
        match partition(self.len(), |page| (self.segment(page), self.first(page)) <= key)
            .checked_sub(1)
        {
            Some(page) if self.segment(page) == place.segment => Ok(page),
            Some(_) | None => Err(StoreError::InvalidExtent),
        }
    }
}

/// One array of a loaded entry: its place, and once resolved, the array page holding it, its
/// bytes' start and end in that page, its layout and how many versions of the entry precede it
/// in block order, all and inline.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Array {
    place: Place,
    resolved: Option<Resolved>,
}

// reason: arrays are stored in bulk by loaded entries; the bound catches a field that grows one past a cache's worth.
const _: () = assert!(size_of::<Array>() <= 128);

#[derive(Debug, Clone, Copy)]
struct Resolved {
    page: u32,
    bytes: (u16, u16),
    layout: Layout,
    before: usize,
    inline_before: usize,
}

/// A version of a loaded entry: an inline version, or version `index` of array `array`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Version {
    Inline(usize),
    Array { array: usize, index: u32 },
}

/// The version a selection at block offset `offset` in segment terms chooses from an entry's
/// arrays and its latest inline version at or before the block: the greatest array whose first
/// block is at or before the block, unless the inline version lies in a later segment. An array
/// in the block's own segment that starts after it is skipped for the previous one, which ends
/// before that segment. Returns the array's position and the inline choice otherwise.
pub(crate) fn choose(
    arrays: &[Array],
    domain: Domain,
    inline: Option<u32>,
    block: u32,
) -> Option<Choice> {
    let array = arrays
        .iter()
        .enumerate()
        .rfind(|(_, array)| array_start(domain, array.place) <= block)
        .map(|(position, array)| (position, segment_start(domain, array.place.segment)));
    match (array, inline) {
        (Some((_, start)), Some(inline)) if inline >= start + SEGMENT => Some(Choice::Inline),
        (Some((array, start)), _) => {
            Some(Choice::Array { array, offset: (block - start).min(SEGMENT - 1) })
        }
        (None, Some(_)) => Some(Choice::Inline),
        (None, None) => None,
    }
}

/// The first block of the array at `place` in a region over `domain`.
fn array_start(domain: Domain, place: Place) -> u32 {
    segment_start(domain, place.segment) + u32::from(place.first)
}

/// What [`choose`] selected: the inline version, or array `array` read at segment offset
/// `offset`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Choice {
    Inline,
    Array { array: usize, offset: u32 },
}

/// What decoding a missed frame uses and keeps nothing of between reads: a zstd context, created
/// at the first miss and loading no dictionary, so Keys pages decode with their reader's
/// dictionary and array pages without one, and the buffer a stored frame is read into. The
/// readers it is lent to share it, and its owner charges it once,
/// [`Descriptor::decoding_workspace`].
#[derive(Default)]
pub(crate) struct Decoding {
    context: Option<zstd::zstd_safe::DCtx<'static>>,
    frame: Vec<u8>,
}

/// One paged region opened for reading.
pub(crate) struct Pages<'file> {
    file: crate::file::Input<'file>,
    cached: Option<Cached>,
    base: u64,
    descriptor: Descriptor,
    index: PageIndex,
    arrays: Option<ArrayIndex>,
    /// The decoder dictionary prepared from the file's Keys dictionary, when the region binds one.
    dictionary: Option<Arc<zstd::zstd_safe::DDict<'static>>>,
    budget: usize,
    /// The page decoded last, so consecutive reads of one page decode it once.
    last: Option<(usize, Frame)>,
    /// The array page decoded last in each segment, by segment once one is read. A walk in key
    /// order reaches a segment's arrays in slot order, so it decodes each array page once.
    last_array: Vec<Option<(usize, Arc<[u8]>)>>,
    reads: Reads,
    /// The identity of the file whose writer returned this reader over the region it just wrote.
    written: Option<sp_core::H256>,
}

/// The file identity a reader's pages and sections are cached under, the store cache, and the
/// file's checked facts that damage invalidates.
pub(crate) struct Cached {
    file: crate::File,
    cache: Arc<Cache>,
    checked: Option<Arc<parking_lot::Mutex<crate::pin::Checked>>>,
}

/// How a frame's bytes are stored.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Coding {
    /// As the decoded bytes.
    Raw,
    /// Compressed without a dictionary.
    Plain,
    /// Compressed with the Keys dictionary when the region binds one.
    Keyed,
}

/// What keeps a region's checked `PageIndex` once a reader has read it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Keeping {
    /// The store cache, shared with every reader.
    Cache,
    /// The checked region its file's identity keeps.
    Identity,
}

/// Bytes of a file a reader checks against their CRC32C.
#[derive(Clone, Copy)]
struct Section {
    /// Where the bytes start in the file.
    at: u64,
    /// How many bytes there are.
    length: u64,
    /// Their CRC32C.
    crc: u32,
}

/// What a region's open holds its workspace against and counts its reads in.
struct Reading<'reading> {
    /// The charge the open's workspace holds.
    charge: &'reading mut Workspace,
    /// The reads the open made.
    reads: &'reading mut Reads,
}

fn read_dictionary(
    file: &crate::file::Input<'_>,
    cached: Option<&Cached>,
    dictionary: &Section,
    reading: Reading<'_>,
) -> Result<Arc<zstd::zstd_safe::DDict<'static>>, StoreError> {
    let Section { at, length, crc } = *dictionary;
    let length32 = crate::file::raw::length(size(length)?)?;
    reading.charge.hold(size(shared_bytes(prepared_bytes(length))?)?)?;
    let held = cached
        .and_then(|cached| cached.cache.get(&cached.file, Role::Dictionary, at, length32, crc));
    let frame = match held {
        Some(frame) => frame,
        None => {
            crate::probe::reach(crate::probe::Site::DictionaryMissed);
            match cached {
                Some(cached) => cached.cache.or_insert(
                    &cached.file,
                    Role::Dictionary,
                    at,
                    length32,
                    crc,
                    || initialize_dictionary(file, reading, dictionary),
                )?,
                None => initialize_dictionary(file, reading, dictionary)?,
            }
        }
    };
    // reason: only a dictionary initializer writes this cache role.
    let Frame::Dictionary(prepared) = frame else {
        unreachable!("a cached Keys dictionary");
    };
    Ok(prepared)
}

/// The prepared Keys dictionary frame of the `dictionary` bytes, read from the file and charged.
fn initialize_dictionary(
    file: &crate::file::Input<'_>,
    reading: Reading<'_>,
    dictionary: &Section,
) -> Result<Frame, StoreError> {
    let Section { at, length, crc } = *dictionary;
    let Reading { charge, reads } = reading;
    charge.hold(size(shared_bytes(length)?)?)?;
    let bytes = read_shared(file.file()?, at, size(length)?)?;
    reads.span_requests += 1;
    reads.requested_bytes += length;
    if checksum(&bytes) != crc {
        return Err(StoreError::ChecksumMismatch);
    }
    Ok(Frame::Dictionary(Arc::new(prepare(&bytes)?)))
}

/// The `ArrayIndex` held in the `section` the descriptor declares, from the store cache or the
/// file.
fn read_array_index(
    file: &crate::file::Input<'_>,
    cached: Option<&Cached>,
    section: &Section,
    descriptor: &Descriptor,
    reading: Reading<'_>,
) -> Result<ArrayIndex, StoreError> {
    let Reading { charge, reads } = reading;
    let length32 = crate::file::raw::length(size(section.length)?)?;
    charge.hold(size(shared_bytes(section.length)?)?)?;
    let frame = match cached {
        Some(cached) => cached.cache.or_insert(
            &cached.file,
            Role::ArrayIndex,
            section.at,
            length32,
            section.crc,
            || initialize_array_index(file, reads, section, descriptor),
        )?,
        None => initialize_array_index(file, reads, section, descriptor)?,
    };
    // reason: only an `ArrayIndex` initializer writes this cache role.
    let Frame::ArrayIndex(arrays) = frame else { unreachable!("a cached ArrayIndex") };
    Ok(arrays)
}

/// The `ArrayIndex` frame of the `section` bytes, read from the file and checked against their
/// CRC32C and the descriptor.
fn initialize_array_index(
    file: &crate::file::Input<'_>,
    reads: &mut Reads,
    section: &Section,
    descriptor: &Descriptor,
) -> Result<Frame, StoreError> {
    let Section { at, length, crc } = *section;
    let bytes = read_shared(file.file()?, at, size(length)?)?;
    reads.span_requests += 1;
    reads.requested_bytes += length;
    if checksum(&bytes) != crc {
        return Err(StoreError::ChecksumMismatch);
    }
    Ok(Frame::ArrayIndex(ArrayIndex::parse(bytes, descriptor)?))
}

/// The section `section` of a region at `base`.
fn section_of(descriptor: &Descriptor, base: u64, section: usize) -> Result<Section, StoreError> {
    let &(length, crc) = descriptor.sections.get(section).expect("a section index names a section");
    Ok(Section { at: add(base, descriptor.start(section))?, length, crc })
}

/// The `PageIndex` bytes of `section`: the cache holds them checked against `descriptor`
/// when they were read; ones read from the file are checked against their CRC32C and
/// `descriptor` before the cache keeps them when `keeping` names it.
fn read_page_index(
    file: &crate::file::Input<'_>,
    cached: Option<&Cached>,
    section: &Section,
    keeping: Keeping,
    reading: Reading<'_>,
    descriptor: &Descriptor,
) -> Result<Arc<[u8]>, StoreError> {
    let role = Role::PageIndex;
    let Section { at, length, crc } = *section;
    let Reading { charge, reads } = reading;
    let length32 = crate::file::raw::length(size(length)?)?;
    // The reader holds the section, shared with the cache, whether or not it hit.
    charge.hold(size(shared_bytes(length)?)?)?;
    if let Some(cached) = cached
        && let Some(frame) = cached.cache.get(&cached.file, role, at, length32, crc)
    {
        return Ok(frame.payload().0);
    }
    let bytes = read_shared(file.file()?, at, size(length)?)?;
    reads.span_requests += 1;
    reads.requested_bytes += length;
    if checksum(&bytes) != crc {
        return Err(StoreError::ChecksumMismatch);
    }
    PageIndex::check(Arc::clone(&bytes), descriptor).map(drop)?;
    if let Some(cached) = cached
        && keeping == Keeping::Cache
    {
        let frame = Frame::Payload { bytes: Arc::clone(&bytes), runs: None };
        cached.cache.share(&cached.file, role, at, length32, crc, &frame);
    }
    Ok(bytes)
}

/// Where a region's reader takes its file's Keys dictionary from.
pub(crate) enum Keys {
    /// The file's Keys dictionary section, which starts at this offset.
    At(u64),
    /// The dictionary a reader of another of the file's regions prepared, from a section of
    /// `bound` length and CRC32C.
    Prepared { bound: (u64, u32), prepared: Arc<zstd::zstd_safe::DDict<'static>> },
}

/// What opening a region reads: its `PageIndex`, its `ArrayIndex` and prepared dictionary when it
/// has them, and the reads that took.
struct Opened {
    index: PageIndex,
    arrays: Option<ArrayIndex>,
    dictionary: Option<Arc<zstd::zstd_safe::DDict<'static>>>,
    reads: Reads,
}

impl<'file> Pages<'file> {
    /// Opens the region at `base` that `descriptor` declares, whose file's Keys dictionary
    /// `dictionary` gives when the descriptor binds one: its `PageIndex`, `ArrayIndex` and
    /// dictionary come from the store's cache when `cached` names one, else from the file,
    /// checked against their CRCs.
    pub(crate) fn open(
        file: crate::file::Input<'file>,
        base: u64,
        descriptor: Descriptor,
        dictionary: Option<Keys>,
        budget: usize,
        cached: Option<Cached>,
    ) -> Result<Self, StoreError> {
        if size(descriptor.row_workspace()?)? > budget {
            return Err(StoreError::InsufficientMemory);
        }
        Self::opened(file, base, descriptor, dictionary, budget, cached, None)
    }

    /// What opening the region at `base` that `descriptor` declares reads, taking the region's
    /// `PageIndex` from `kept`, the checked region its file's identity keeps, once a reader has
    /// read it there, and keeping the one this reader reads.
    fn read_region(
        file: &crate::file::Input<'_>,
        base: u64,
        descriptor: &Descriptor,
        dictionary: Option<Keys>,
        budget: usize,
        cached: Option<&Cached>,
        kept: Option<&crate::pin::CheckedRegion>,
    ) -> Result<Opened, StoreError> {
        let mut charge = Workspace::bounded(budget);
        let mut reads = Reads::default();
        // The reader holds a kept `PageIndex`, shared with the identity keeping it.
        let held = match kept.and_then(|kept| kept.index().get()) {
            Some(index) if descriptor.counts.rows != 0 => {
                charge.hold(size(shared_bytes(descriptor.sections[INDEX].0)?)?)?;
                Some(index.clone())
            }
            Some(_) | None => None,
        };
        // The `ArrayIndex` offsets, cached or computed below, take a word per array page.
        let offsets = match descriptor.counts.array_pages {
            0 => 0,
            pages => size(shared_bytes(pages.saturating_mul(8))?)?,
        };
        charge.hold(offsets)?;
        if descriptor.counts.rows == 0 {
            let index =
                PageIndex { first: descriptor.domain.first, count: 0, bytes: Arc::from([]) };
            if let Some(kept) = kept {
                let _ = kept.index().get_or_init(|| index.clone());
            }
            return Ok(Opened { index, arrays: None, dictionary: None, reads });
        }
        // An open takes a kept or cached `PageIndex` as checked, so it costs the same for
        // every region however many pages it has.
        let index = match held {
            Some(index) => index,
            None => {
                let keeping = match kept {
                    Some(_) => Keeping::Identity,
                    None => Keeping::Cache,
                };
                let index = read_page_index(
                    file,
                    cached,
                    &section_of(descriptor, base, INDEX)?,
                    keeping,
                    Reading { charge: &mut charge, reads: &mut reads },
                    descriptor,
                )?;
                let index = PageIndex::checked(index, descriptor)?;
                if let Some(kept) = kept {
                    let _ = kept.index().get_or_init(|| index.clone());
                }
                index
            }
        };
        let arrays = match descriptor.counts.array_pages {
            0 => None,
            _ => Some(read_array_index(
                file,
                cached,
                &section_of(descriptor, base, ARRAY_INDEX)?,
                descriptor,
                Reading { charge: &mut charge, reads: &mut reads },
            )?),
        };
        let dictionary = match (descriptor.dictionary, dictionary) {
            ((0, _), None) => None,
            ((length @ 1.., crc), Some(Keys::At(at))) => Some(read_dictionary(
                file,
                cached,
                &Section { at, length, crc },
                Reading { charge: &mut charge, reads: &mut reads },
            )?),
            (binding, Some(Keys::Prepared { bound, prepared })) if binding == bound => {
                Some(prepared)
            }
            (_, None | Some(Keys::Prepared { bound: _, prepared: _ })) | ((0, _), Some(_)) => {
                return Err(StoreError::MalformedPage);
            }
        };
        Ok(Opened { index, arrays, dictionary, reads })
    }

    /// [`Pages::open`], taking the region's `PageIndex` from `kept`, the checked region its
    /// file's identity keeps, once a reader has read it there, and keeping the one this reader
    /// reads.
    fn opened(
        file: crate::file::Input<'file>,
        base: u64,
        descriptor: Descriptor,
        dictionary: Option<Keys>,
        budget: usize,
        cached: Option<Cached>,
        kept: Option<&crate::pin::CheckedRegion>,
    ) -> Result<Self, StoreError> {
        let result =
            Self::read_region(&file, base, &descriptor, dictionary, budget, cached.as_ref(), kept);
        match result {
            Ok(opened) => {
                let pages = Self {
                    file,
                    cached,
                    base,
                    descriptor,
                    index: opened.index,
                    arrays: opened.arrays,
                    dictionary: opened.dictionary,
                    budget,
                    last: None,
                    last_array: Vec::new(),
                    reads: opened.reads,
                    written: None,
                };
                crate::probe::reach(crate::probe::Site::PagesOpened(crate::probe::Seen(&pages)));
                Ok(pages)
            }
            Err(error) => Err(match &cached {
                Some(cached) => local_error(&cached.file, cached.checked.as_deref(), error),
                None => error,
            }),
        }
    }

    /// The reader of `region`, a descriptor the checked directory of `identity`'s file holds,
    /// whose file's Keys dictionary starts at `dictionary` when the region binds one.
    pub(crate) fn from_region(
        file: crate::file::Input<'file>,
        identity: &crate::File,
        region: &crate::pin::CheckedRegion,
        dictionary: Option<u64>,
        budget: usize,
        cache: Arc<Cache>,
        checked: Arc<parking_lot::Mutex<crate::pin::Checked>>,
    ) -> Result<Self, StoreError> {
        Self::opened(
            file,
            region.region().base(),
            region.region().descriptor()?.clone(),
            dictionary.map(Keys::At),
            budget,
            Some(Cached { file: *identity, cache, checked: Some(checked) }),
            Some(region),
        )
    }

    /// Marks this reader as the one the writer returned over the region it just wrote.
    pub(crate) fn mark_written(&mut self, hash: &sp_core::H256) {
        self.written = Some(*hash);
    }

    /// The read counters of this reader.
    pub(crate) const fn reads(&self) -> &Reads {
        &self.reads
    }

    /// The read counters of this reader, for a caller that takes or adds to them.
    pub(crate) const fn reads_mut(&mut self) -> &mut Reads {
        &mut self.reads
    }

    /// Adds the directory reads that found this region.
    pub(crate) fn add_reads(&mut self, reads: &Reads) {
        self.reads.span_requests += reads.span_requests;
        self.reads.requested_bytes += reads.requested_bytes;
    }

    /// The file offset of the Keys page holding `key`'s entry, found from the `PageIndex` alone.
    #[cfg(feature = "testing")]
    pub(crate) fn page_of(&self, key: &[u8]) -> Result<Option<u64>, StoreError> {
        self.index.seek(key).map(|page| self.frame_at(page)).transpose()
    }

    /// The byte range of the region's Pages in the file, for tests that alter a region's own
    /// bytes.
    #[cfg(feature = "testing")]
    pub(crate) fn payloads(&self) -> core::ops::Range<u64> {
        self.sections().into_iter().nth(PAGES).expect("every region descriptor has a Pages section")
    }

    /// Each section's byte range in the file, Pages, `PageIndex`, Array pages then `ArrayIndex`;
    /// tests alter a region's own bytes through these.
    #[cfg(any(test, feature = "testing"))]
    pub(crate) fn sections(&self) -> Vec<core::ops::Range<u64>> {
        let mut ranges = Vec::with_capacity(self.descriptor.sections.len());
        for (section, bytes) in self.descriptor.sections.iter().enumerate() {
            let start = self.base + self.descriptor.start(section);
            ranges.push(start..start + bytes.0);
        }
        ranges
    }

    /// The file's Keys dictionary as this reader prepared it, for readers of the file's other
    /// regions.
    pub(crate) fn keys(&self) -> Option<Keys> {
        let prepared = self.dictionary.as_ref()?;
        Some(Keys::Prepared { bound: self.descriptor.dictionary, prepared: Arc::clone(prepared) })
    }

    pub(crate) fn descriptor(&self) -> &Descriptor {
        &self.descriptor
    }

    pub(crate) fn index(&self) -> &PageIndex {
        &self.index
    }

    pub(crate) fn release_workspace(mut self) -> Self {
        self.last = None;
        self.last_array = Vec::new();
        self
    }

    /// The workspace one read of this region that fills rows holds.
    pub(crate) fn row_required(&self) -> Result<usize, StoreError> {
        size(self.descriptor.row_workspace()?)
    }

    /// A kept file's decoded-content failure marks the file damaged and becomes Backend.
    pub(crate) fn error(&self, error: StoreError) -> StoreError {
        match &self.cached {
            Some(cached) => local_error(&cached.file, cached.checked.as_deref(), error),
            None => error,
        }
    }

    fn frame_at(&self, page: usize) -> Result<u64, StoreError> {
        add(add(self.base, self.descriptor.start(PAGES))?, self.index.at(page))
    }

    /// Counts a page share taken from the store's cache.
    fn count_hit(&mut self) {
        crate::probe::reach(crate::probe::Site::CacheHit(crate::probe::Seen(self)));
        self.reads.cache_hits += 1;
    }

    /// Counts page `page`'s decompression; `None` names an array page.
    fn count_decoded(&mut self, page: Option<usize>) {
        crate::probe::reach(crate::probe::Site::PageDecoded {
            pages: crate::probe::Seen(self),
            part: page.map(|page| self.index.part(page)),
        });
        if let Some(page) = page {
            self.reads.requested_bytes += u64::from(self.index.len_of(page));
        }
        self.reads.unit_decodes += 1;
    }

    /// Decodes a frame of `decoded` bytes and CRC32C `crc`, stored as `coding` says, into bytes
    /// its caller shares with the store cache once checked.
    fn decode_frame(
        &self,
        decoding: &mut Decoding,
        decoded: u32,
        crc: u32,
        coding: Coding,
        compressed: &[u8],
    ) -> Result<Arc<[u8]>, StoreError> {
        let output: Arc<[u8]> = if coding == Coding::Raw {
            if compressed.len() != widen(decoded) {
                return Err(StoreError::InvalidExtent);
            }
            Arc::from(compressed)
        } else {
            let mut output: Arc<[u8]> = core::iter::repeat_n(0, widen(decoded)).collect();
            // reason: the bytes were just allocated and have one owner.
            let buffer = Arc::get_mut(&mut output).expect("the bytes have one owner");
            self.decompress(decoding, decoded, coding, compressed, buffer)?;
            output
        };
        if checksum(&output) != crc {
            return Err(StoreError::ChecksumMismatch);
        }
        Ok(output)
    }

    /// Decompresses a frame of `decoded` bytes, compressed as `coding` says, into `buffer`, which
    /// they fill.
    fn decompress(
        &self,
        decoding: &mut Decoding,
        decoded: u32,
        coding: Coding,
        compressed: &[u8],
        buffer: &mut [u8],
    ) -> Result<(), StoreError> {
        frame_header(compressed, decoded)?;
        let decoder = match &mut decoding.context {
            Some(context) => context,
            empty @ None => {
                let created = zstd::zstd_safe::DCtx::try_create();
                let Some(context) = created else { return Err(StoreError::OutOfMemory) };
                empty.insert(context)
            }
        };
        let Ok(written) = (match (coding, &self.dictionary) {
            (Coding::Keyed, Some(prepared)) => {
                decoder.decompress_using_ddict(buffer, compressed, prepared)
            }
            (Coding::Raw | Coding::Plain, _) | (Coding::Keyed, None) => {
                decoder.decompress(buffer, compressed)
            }
        }) else {
            return Err(StoreError::MalformedFrame);
        };
        if written != widen(decoded) {
            return Err(StoreError::ChecksumMismatch);
        }
        Ok(())
    }

    /// Shares the checked decoded frame at `at` of `decoded` bytes and CRC32C `crc` with the
    /// store cache.
    fn share(&self, at: u64, decoded: u32, crc: u32, output: &Frame) {
        if let Some(cached) = &self.cached {
            cached.cache.share(&cached.file, Role::Payload, at, decoded, crc, output);
        }
    }

    /// Runs `decode` over page `page`'s stored frame.
    fn compressed<T>(
        &mut self,
        decoding: &mut Decoding,
        page: usize,
        decode: impl FnOnce(&Self, &mut Decoding, &[u8]) -> Result<T, StoreError>,
    ) -> Result<T, StoreError> {
        let at = self.frame_at(page)?;
        self.read_frame(decoding, at, widen(self.index.len_of(page)), decode)
    }

    /// Runs `decode` over the `length` stored bytes at `at`, read into `decoding`'s frame buffer.
    fn read_frame<T>(
        &mut self,
        decoding: &mut Decoding,
        at: u64,
        length: usize,
        decode: impl FnOnce(&Self, &mut Decoding, &[u8]) -> Result<T, StoreError>,
    ) -> Result<T, StoreError> {
        Workspace::bounded(self.budget).hold(length)?;
        let mut frame = core::mem::take(&mut decoding.frame);
        if frame.len() < length {
            frame.clear();
            let Ok(()) = frame.try_reserve_exact(length) else {
                return Err(StoreError::OutOfMemory);
            };
            frame.resize(length, 0);
        }
        let window = frame.get_mut(..length).expect("the buffer holds the frame");
        let decoded = self.read_window(window, at).and_then(|()| decode(self, decoding, window));
        decoding.frame = frame;
        decoded
    }

    /// Reads the stored bytes at `at` into `window`, one span request.
    fn read_window(&mut self, window: &mut [u8], at: u64) -> Result<(), StoreError> {
        self.file.file()?.read_exact_at(window, at).map_err(StoreError::Read)?;
        self.reads.span_requests += 1;
        Ok(())
    }

    /// Reads and decodes page `page`, with the checked headers of its runs, into a frame it
    /// shares with the store cache. A long header is one frame, under its first page, whatever
    /// the pages it takes.
    fn decode(&mut self, decoding: &mut Decoding, page: usize) -> Result<Frame, StoreError> {
        let (at, decoded, crc) =
            (self.frame_at(page)?, self.index.decoded(page), self.index.crc(page));
        let (bytes, runs) = match self.index.part(page) {
            Part::Header => {
                let bytes = self.long_header(decoding, page)?;
                let header = self.check_long(page, &bytes)?;
                (bytes, Some(Arc::from([header])))
            }
            part @ (Part::Runs | Part::More | Part::Values) => {
                let coding = self.index.coding(page);
                let bytes = self.compressed(decoding, page, |pages, decoding, compressed| {
                    pages.decode_frame(decoding, decoded, crc, coding, compressed)
                })?;
                let runs =
                    if part == Part::Runs { Some(self.check_runs(page, &bytes)?) } else { None };
                self.count_decoded(Some(page));
                (bytes, runs)
            }
        };
        let frame = Frame::Payload { bytes, runs };
        self.share(at, decoded, crc, &frame);
        Ok(frame)
    }

    /// The whole long header that starts on page `page`. The `PageIndex`'s decoded lengths bound
    /// it before a page of it is decoded. Each page is decoded into its place in the bytes, so
    /// beside them only one page's frame is live. The open checked `maxima.header` within the
    /// budget.
    fn long_header(
        &mut self,
        decoding: &mut Decoding,
        page: usize,
    ) -> Result<Arc<[u8]>, StoreError> {
        let more = (page + 1..self.index.len())
            .take_while(|&next| self.index.part(next) == Part::More)
            .count();
        let parts = page..page + 1 + more;
        let total = parts.clone().map(|part| u64::from(self.index.decoded(part))).sum::<u64>();
        if total > self.descriptor.maxima.header {
            return Err(StoreError::MalformedPage);
        }
        let mut header: Arc<[u8]> = core::iter::repeat_n(0, size(total)?).collect();
        // reason: the bytes were just allocated and have one owner.
        let mut rest = Arc::get_mut(&mut header).expect("the bytes have one owner");
        for part in parts {
            let (decoded, crc) = (self.index.decoded(part), self.index.crc(part));
            let (buffer, after) = rest
                .split_at_mut_checked(widen(decoded))
                .expect("the header's length is its pages' sum");
            rest = after;
            let coding = self.index.coding(part);
            self.compressed(decoding, part, |pages, decoding, compressed| {
                pages.decompress(decoding, decoded, coding, compressed, &mut *buffer)
            })?;
            if checksum(buffer) != crc {
                return Err(StoreError::ChecksumMismatch);
            }
            self.count_decoded(Some(part));
        }
        Ok(header)
    }

    /// The cached decoded frame at `at`.
    fn cached_frame(&self, at: u64, decoded: u32, crc: u32) -> Option<Frame> {
        self.cached
            .as_ref()
            .and_then(|cached| cached.cache.get(&cached.file, Role::Payload, at, decoded, crc))
    }

    /// The cached decoded page `page`.
    fn cached(&self, page: usize) -> Result<Option<Frame>, StoreError> {
        let at = self.frame_at(page)?;
        Ok(self.cached_frame(at, self.index.decoded(page), self.index.crc(page)))
    }

    /// Decoded page `page`: the reader's last page, which no read counts again, a share from the
    /// store cache, or else its frame read and decoded. The reader lets go of its last page before
    /// reading a missed one, so beside what its caller holds it keeps one page's frame and decoded
    /// bytes, which its workspace charges.
    fn page(&mut self, decoding: &mut Decoding, page: usize) -> Result<Frame, StoreError> {
        if let Some((last, frame)) = &self.last
            && *last == page
        {
            return Ok(frame.clone());
        }
        let frame = match self.cached(page)? {
            Some(hit) => {
                self.count_hit();
                hit
            }
            None => {
                self.last = None;
                self.decode(decoding, page)?
            }
        };
        self.last = Some((page, frame.clone()));
        Ok(frame)
    }

    /// Decoded array page `page`, compressed without a dictionary.
    fn array_page(
        &mut self,
        decoding: &mut Decoding,
        page: usize,
    ) -> Result<Arc<[u8]>, StoreError> {
        let Some(arrays) = self.arrays.as_ref() else { return Err(slot_error()) };
        let segment = widen(arrays.segment(page));
        if let Some(Some((last, bytes))) = self.last_array.get(segment)
            && *last == page
        {
            return Ok(Arc::clone(bytes));
        }
        let start = arrays.offsets.get(page).expect("an array page has an offset");
        let at = add(add(self.base, self.descriptor.start(ARRAYS))?, *start)?;
        let (length, decoded, crc) = (arrays.len_of(page), arrays.decoded(page), arrays.crc(page));
        let bytes = match self.cached_frame(at, decoded, crc) {
            Some(hit) => {
                self.count_hit();
                hit.payload().0
            }
            None => {
                let bytes =
                    self.read_frame(decoding, at, widen(length), |pages, decoding, compressed| {
                        pages.decode_frame(decoding, decoded, crc, Coding::Plain, compressed)
                    })?;
                self.reads.requested_bytes += u64::from(length);
                let frame = Frame::Payload { bytes, runs: None };
                self.share(at, decoded, crc, &frame);
                self.count_decoded(None);
                frame.payload().0
            }
        };
        if self.last_array.is_empty() {
            self.last_array.resize(widen(segments(self.descriptor.domain)), None);
        }
        // reason: the checked `ArrayIndex` names segments of the region only.
        let last =
            self.last_array.get_mut(segment).expect("an array page's segment is the region's");
        *last = Some((page, Arc::clone(&bytes)));
        Ok(bytes)
    }

    /// Resolves array `array` of `loaded`: its page, its bytes there and its layout.
    fn resolve_one(
        &mut self,
        decoding: &mut Decoding,
        loaded: &mut Loaded,
        array: usize,
    ) -> Result<(), StoreError> {
        let slot = loaded.arrays.get_mut(array).expect("the entry names the array");
        if slot.resolved.is_some() {
            return Ok(());
        }
        let (page, (start, end), layout) = self.direct(decoding, slot.place)?;
        slot.resolved = Some(Resolved {
            page: narrow(page),
            bytes: (
                u16::try_from(start).expect("an array offset fits an array page"),
                u16::try_from(end).expect("an array offset fits an array page"),
            ),
            layout,
            before: 0,
            inline_before: 0,
        });
        Ok(())
    }

    /// Resolves every array of `loaded` and places each among the entry's versions in block
    /// order, so the entry's versions are indexed as one sequence.
    fn resolve(&mut self, decoding: &mut Decoding, loaded: &mut Loaded) -> Result<(), StoreError> {
        let mut before = 0;
        for array in 0..loaded.arrays.len() {
            self.resolve_one(decoding, loaded, array)?;
            let start = segment_start(self.descriptor.domain, loaded.array(array).place.segment)
                .max(self.descriptor.domain.first)
                - self.descriptor.domain.first;
            let inline_before = loaded.header.from(loaded.held.bytes(), start);
            let slot = loaded.arrays.get_mut(array).expect("the entry names the array");
            // reason: resolved above.
            let resolved = slot.resolved.as_mut().expect("the array was resolved above");
            resolved.inline_before = inline_before;
            resolved.before = inline_before + before;
            before += widen(resolved.layout.versions());
        }
        Ok(())
    }

    /// The run at walk position `at`: run `run` of page `page`'s run table, or the long run whose
    /// header starts on `page` when `run` is 0. Coordinates naming no run refuse as Backend
    /// before any page is parsed, without marking the file damaged.
    pub(crate) fn run_at<'pages>(
        &'pages mut self,
        decoding: &'pages mut Decoding,
        at: At,
    ) -> Result<Run<'pages, 'file>, StoreError> {
        let loaded = self.placed(decoding, at)?;
        Ok(Run { pages: self, decoding, loaded })
    }

    /// The run of `key`, found through the `PageIndex` as [`Pages::select`] finds it.
    pub(crate) fn run_of<'pages>(
        &'pages mut self,
        decoding: &'pages mut Decoding,
        key: &[u8],
    ) -> Result<Option<Run<'pages, 'file>>, StoreError> {
        let loaded = match self.find(decoding, key) {
            Ok(loaded) => loaded,
            Err(error) => return Err(self.error(error)),
        };
        Ok(loaded.map(|loaded| Run { pages: self, decoding, loaded }))
    }

    /// The run [`Pages::run_at`] names, its arrays unresolved.
    fn placed(&mut self, decoding: &mut Decoding, at: At) -> Result<Loaded, StoreError> {
        let (page, run) = (widen(at.page), widen(at.run));
        if page >= self.index.len() {
            return Err(misplaced());
        }
        match (self.index.part(page), run) {
            (Part::Runs, _) | (Part::Header, 0) => {}
            (Part::Header | Part::More | Part::Values, _) => return Err(misplaced()),
        }
        match self.load(decoding, page, run) {
            Ok(Some(loaded)) => Ok(loaded),
            Ok(None) => Err(misplaced()),
            Err(error) => Err(self.error(error)),
        }
    }

    /// The ordinal after the last entry starting on fenced page `page`: the next fenced page's
    /// first, or the region's entry count.
    fn ordinal_after(&self, page: usize) -> u64 {
        match self.index.next_fenced(page) {
            Some(next) => u64::from(self.index.ordinal(next)),
            None => self.descriptor.counts.runs,
        }
    }

    /// The header of the run at `at` of Runs page `page`, parsed and checked within its own
    /// extent up to `end`, which its header and values fill.
    fn run(&self, bytes: &[u8], page: usize, at: usize, end: usize) -> Result<Header, StoreError> {
        let entry = bytes.get(..end).expect("a run's extent lies inside its page");
        let header = Header::parse(entry, at, &self.descriptor)?;
        if wide(header.after()).checked_add(header.values(entry)) != Some(wide(end)) {
            return Err(StoreError::InvalidExtent);
        }
        if self.index.raw(page) && header.arrays.is_none() {
            return Err(StoreError::MalformedPage);
        }
        Ok(header)
    }

    /// Checks Runs page `page` whole when it is decoded, before the store cache shares it: its
    /// ordinals, its run table's offsets, each run's header, its first key under its fence, its
    /// keys increasing and, on the region's last fenced page, its last key the region's. Its
    /// runs' headers, in table order, are kept beside the page for every later read of it.
    fn check_runs(&self, page: usize, bytes: &[u8]) -> Result<Arc<[Header]>, StoreError> {
        let count = table(bytes)?;
        if u64::from(self.index.ordinal(page)) + wide(count) != self.ordinal_after(page) {
            return Err(StoreError::MalformedPage);
        }
        if offset(bytes, 0) != 2 + 2 * count {
            return Err(StoreError::MalformedPage);
        }
        let mut runs: Arc<[Header]> = core::iter::repeat_n(Header::default(), count).collect();
        // reason: the headers were just allocated and have one owner.
        let headers = Arc::get_mut(&mut runs).expect("the headers have one owner");
        let mut previous: Option<&[u8]> = None;
        for (run, slot) in headers.iter_mut().enumerate() {
            let (at, end) = (offset(bytes, run), extent(bytes, run, count));
            if end < at || end > bytes.len() {
                return Err(StoreError::MalformedPage);
            }
            let header = self.run(bytes, page, at, end)?;
            *slot = header;
            let key = bytes.get(header.key()).expect("a checked run's key lies inside its page");
            match previous {
                None if !self.index.fence(page).is_some_and(|fence| key.starts_with(fence)) => {
                    return Err(StoreError::MalformedPage);
                }
                Some(previous) if previous >= key => {
                    return Err(StoreError::InvalidOrder);
                }
                _ => {}
            }
            previous = Some(key);
        }
        if self.index.next_fenced(page).is_none() && previous != Some(self.index.last()) {
            return Err(StoreError::MalformedPage);
        }
        Ok(runs)
    }

    /// Run `run` of a checked Runs page, sharing its decoded bytes and kept headers.
    fn load_run(
        &self,
        page: usize,
        run: usize,
        bytes: Arc<[u8]>,
        runs: &[Header],
    ) -> Option<Loaded> {
        crate::probe::count(crate::probe::Site::RunLoaded, 1);
        let header = *runs.get(run)?;
        let end = extent(&bytes, run, runs.len());
        let next = if run + 1 < runs.len() {
            Some(At { page: narrow(page), run: narrow(run + 1) })
        } else {
            self.index.next_fenced(page).map(|next| At { page: narrow(next), run: 0 })
        };
        let arrays = header.arrays(&bytes, self.descriptor.domain);
        Some(Loaded {
            at: At { page: narrow(page), run: narrow(run) },
            held: Held::Page { page: bytes, range: 0..end },
            header,
            arrays,
            values: Values::Inline(header.after()),
            next,
        })
    }

    /// Run `run` of the fenced page `page`, its arrays unresolved; `None` past a Runs page's
    /// table.
    fn load(
        &mut self,
        decoding: &mut Decoding,
        page: usize,
        run: usize,
    ) -> Result<Option<Loaded>, StoreError> {
        match self.index.part(page) {
            Part::Runs => {
                // reason: a Runs page's table, ordinals, run headers, fence and key order were
                // checked when it was decoded, which kept its runs' headers.
                let (bytes, runs) = self.page(decoding, page)?.payload();
                let runs = runs.expect("a Runs page's headers");
                Ok(self.load_run(page, run, bytes, &runs))
            }
            Part::Header => self.load_long(decoding, page).map(Some),
            Part::More | Part::Values => {
                unreachable!("walks and key index places reach only fenced pages")
            }
        }
    }

    /// Checks the whole long header `bytes` that starts on page `page`: its ordinal, its
    /// versions, the value pages it owns, its key under its fence and, on the region's last
    /// fenced page, its key the region's.
    fn check_long(&self, page: usize, bytes: &[u8]) -> Result<Header, StoreError> {
        crate::probe::reach(crate::probe::Site::LongHeaderChecked(crate::probe::Seen(self)));
        if u64::from(self.index.ordinal(page)) + 1 != self.ordinal_after(page) {
            return Err(StoreError::MalformedPage);
        }
        let header = Header::parse(bytes, 0, &self.descriptor)?;
        let mut tail = bytes.get(header.after()..).expect("a parsed header lies inside its bytes");
        let first = widen(crate::file::raw::u32le(&mut tail)?);
        let values = header.values(bytes);
        let page_bytes = NonZero::new(wide(PAGE)).expect("a page holds bytes");
        let count = size(values.div_ceil(page_bytes.get()))?;
        let key = header.key_in(bytes);
        let values_bad = first.checked_add(count) != Some(page)
            || (first..page).any(|value| {
                self.index.part(value) != Part::Values || self.index.owner(value) != page
            });
        if !tail.is_empty() || values_bad {
            return Err(StoreError::MalformedPage);
        }
        let last_bad = count != 0
            && u64::from(self.index.decoded(page - 1))
                != values - (wide(count) - 1) * page_bytes.get();
        let fence_bad = !self.index.fence(page).is_some_and(|fence| key.starts_with(fence));
        if last_bad || fence_bad {
            return Err(StoreError::MalformedPage);
        }
        if self.index.next_fenced(page).is_none() && key != self.index.last() {
            return Err(StoreError::MalformedPage);
        }
        Ok(header)
    }

    /// The long run whose header starts on the fenced page `page`, its arrays unresolved.
    fn load_long(&mut self, decoding: &mut Decoding, page: usize) -> Result<Loaded, StoreError> {
        crate::probe::count(crate::probe::Site::RunLoaded, 1);
        let (bytes, runs) = self.page(decoding, page)?.payload();
        // reason: the decode of a long header's pages kept its checked header.
        let runs = runs.expect("a long header's frame keeps it");
        let header = *runs.first().expect("a long header is one run");
        let first = u32::from_le_bytes(chunk(&bytes, header.after()));
        let arrays = header.arrays(&bytes, self.descriptor.domain);
        let range = 0..bytes.len();
        let held = Held::Page { page: bytes, range };
        let next = self.index.next_fenced(page).map(|next| At { page: narrow(next), run: 0 });
        Ok(Loaded {
            at: At { page: narrow(page), run: 0 },
            held,
            header,
            arrays,
            values: Values::Paged(first),
            next,
        })
    }

    /// The entry of `key`, its arrays unresolved, from the `PageIndex` fences and one page's run
    /// table or long header.
    fn find(&mut self, decoding: &mut Decoding, key: &[u8]) -> Result<Option<Loaded>, StoreError> {
        if self.past(&Bound::Included(key)) {
            return Ok(None);
        }
        let Some(page) = self.index.seek(key) else { return Ok(None) };
        match self.index.part(page) {
            Part::Header => {
                // reason: a Header page holds one run.
                let loaded = self.load(decoding, page, 0)?.expect("a header page's run");
                Ok(if loaded.key() == key { Some(loaded) } else { None })
            }
            Part::Runs => {
                let (bytes, runs) = self.page(decoding, page)?.payload();
                // reason: a Runs page's decode kept its runs' headers.
                let runs = runs.expect("a Runs page's headers");
                let (mut low, mut high) = (0, runs.len());
                while low < high {
                    let middle = low + (high - low) / 2;
                    let header = runs.get(middle).expect("the middle run exists");
                    match header.key_in(&bytes).cmp(key) {
                        core::cmp::Ordering::Less => low = middle + 1,
                        core::cmp::Ordering::Greater => high = middle,
                        core::cmp::Ordering::Equal => {
                            return Ok(self.load_run(page, middle, bytes, &runs));
                        }
                    }
                }
                Ok(None)
            }
            Part::More | Part::Values => unreachable!("seek returns only fenced pages"),
        }
    }

    /// The version of `loaded` at or before `block` and its block: the later of the greatest
    /// array starting at or before it and the inline run's latest, chosen from the entry alone,
    /// so only the chosen array's page is read.
    fn pick(
        &mut self,
        decoding: &mut Decoding,
        loaded: &mut Loaded,
        block: u32,
    ) -> Result<Option<(Version, u32)>, StoreError> {
        let domain = self.descriptor.domain;
        let Some(offset) = block.checked_sub(domain.first) else { return Ok(None) };
        let bytes = loaded.held.bytes();
        let inline = loaded
            .header
            .latest(bytes, offset)
            .map(|version| (version, domain.first + loaded.header.block(bytes, version)));
        match choose(&loaded.arrays, domain, inline.map(|(_, written)| written), block) {
            None => Ok(None),
            Some(Choice::Inline) => {
                // reason: choose names the inline version only when it exists.
                let (version, written) =
                    inline.expect("choose names an inline version that exists");
                Ok(Some((Version::Inline(version), written)))
            }
            Some(Choice::Array { array, offset: within }) => {
                self.resolve_one(decoding, loaded, array)?;
                let layout = loaded.resolved(array).layout;
                // reason: the array starts at or before the offset, so a version precedes it.
                let index = layout.latest(within).expect("a version precedes the array's offset");
                let start = segment_start(domain, loaded.array(array).place.segment);
                Ok(Some((Version::Array { array, index }, start + layout.offset(index))))
            }
        }
    }

    /// The version of `key` at or before `block`: its entry, block and native payload length.
    /// Decodes one Runs page, or a long run's header pages, and the chosen array's page.
    pub(crate) fn select(
        &mut self,
        decoding: &mut Decoding,
        key: &[u8],
        block: u32,
    ) -> Result<Option<Selected>, StoreError> {
        let result = (|| {
            let Some(loaded) = self.find(decoding, key)? else { return Ok(None) };
            self.selected(decoding, loaded, block)
        })();
        result.map_err(|error| self.error(error))
    }

    /// The version at or before `block` of the entry a key index names at `at`: [`Pages::select`]
    /// without the key search. Decodes the entry's page, and an array's page if it chooses one.
    pub(crate) fn select_at(
        &mut self,
        decoding: &mut Decoding,
        at: At,
        block: u32,
    ) -> Result<Option<Selected>, StoreError> {
        let loaded = self.placed(decoding, at)?;
        let result = self.selected(decoding, loaded, block);
        result.map_err(|error| self.error(error))
    }

    /// The version of `loaded` at or before `block`, chosen from its entry.
    fn selected(
        &mut self,
        decoding: &mut Decoding,
        mut loaded: Loaded,
        block: u32,
    ) -> Result<Option<Selected>, StoreError> {
        let chosen = self.pick(decoding, &mut loaded, block)?;
        let Some((version, written)) = chosen else { return Ok(None) };
        let payload = size(native_len(self.descriptor.kind, loaded.len(version)))?;
        Ok(Some(Selected { chosen: Chosen::Entry { loaded, version }, block: written, payload }))
    }

    /// The version at or before `block` of the array at `place`, from its array page alone: a key
    /// index holds the array's place, so no Keys page is read. `None` before the array's first
    /// block.
    pub(crate) fn select_array(
        &mut self,
        decoding: &mut Decoding,
        place: Place,
        block: u32,
    ) -> Result<Option<Selected>, StoreError> {
        let result = (|| {
            let start = segment_start(self.descriptor.domain, place.segment);
            let Some(offset) = block.checked_sub(start) else { return Ok(None) };
            let (page, (from, to), layout) = self.direct(decoding, place)?;
            let Some(index) = layout.latest(offset.min(SEGMENT - 1)) else { return Ok(None) };
            Ok(Some(Selected {
                chosen: Chosen::Array(Direct {
                    page: narrow(page),
                    bytes: (
                        u16::try_from(from).expect("an array offset fits an array page"),
                        u16::try_from(to).expect("an array offset fits an array page"),
                    ),
                    layout,
                    index,
                }),
                block: start + layout.offset(index),
                payload: size(native_len(self.descriptor.kind, u64::from(layout.len) + 1))?,
            }))
        })();
        result.map_err(|error| self.error(error))
    }

    /// The blocks the array at `place` holds versions at, a bitmap over its segment, from its
    /// array page alone.
    pub(crate) fn array_blocks(
        &mut self,
        decoding: &mut Decoding,
        place: Place,
    ) -> Result<u32, StoreError> {
        let result = self.direct(decoding, place).map(|(_, _, layout)| layout.bitmap);
        result.map_err(|error| self.error(error))
    }

    /// The array at `place`: its array page, its bytes there and its layout.
    fn direct(
        &mut self,
        decoding: &mut Decoding,
        place: Place,
    ) -> Result<(usize, (usize, usize), Layout), StoreError> {
        let Some(arrays) = self.arrays.as_ref() else { return Err(slot_error()) };
        let page = arrays.page(place)?;
        let slot = size(u64::from(place.slot - arrays.first(page)))?;
        let bytes = self.array_page(decoding, page)?;
        let (from, to) = array_range(&bytes, slot)?;
        let range = bytes.get(from..to).expect("an array range lies inside its page");
        let layout = Layout::parse(range, place)?;
        if layout.len >= self.descriptor.maxima.value {
            return Err(StoreError::InvalidExtent);
        }
        Ok((page, (from, to), layout))
    }

    /// The row of `key` holding the version [`Pages::select`] chose, its native payload written
    /// once into the row's own buffer within `allowance`.
    pub(crate) fn row<R: crate::file::raw::StorageRow>(
        &mut self,
        decoding: &mut Decoding,
        key: &[u8],
        selected: &Selected,
        allowance: usize,
    ) -> Result<R, StoreError> {
        let row =
            R::filled(key, selected.block, selected.payload, allowance, |out| {
                match &selected.chosen {
                    Chosen::Entry { loaded, version } => {
                        self.native_into(decoding, loaded, *version, out)
                    }
                    Chosen::Array(direct) => {
                        let result = self.array_native(decoding, direct, out);
                        result.map_err(|error| self.error(error))
                    }
                }
            })?;
        self.reads.logical_decodes += 1;
        Ok(row)
    }

    /// Whether no key of the region is at or after `from`: it is past the region's last key.
    pub(crate) fn past(&self, from: &Bound<&[u8]>) -> bool {
        match *from {
            Bound::Unbounded => false,
            Bound::Included(key) => key > self.index.last(),
            Bound::Excluded(key) => key >= self.index.last(),
        }
    }

    /// Where a key-order walk from `from` starts: the fenced page its `PageIndex` names, then the
    /// first run of that page's run table at or after `from`; none past the region's last key.
    pub(crate) fn walk_from(
        &mut self,
        decoding: &mut Decoding,
        from: &Bound<&[u8]>,
    ) -> Result<Option<At>, StoreError> {
        if self.index.len() == 0 || self.past(from) {
            return Ok(None);
        }
        let first = At { page: narrow(self.index.first_fenced()), run: 0 };
        let (key, page) = match *from {
            Bound::Included(key) | Bound::Excluded(key) => (key, self.index.seek(key)),
            Bound::Unbounded => return Ok(Some(first)),
        };
        // reason: a bound before the first fence starts at the first fenced page.
        let Some(page) = page else { return Ok(Some(first)) };
        if self.index.part(page) != Part::Runs {
            return Ok(Some(At { page: narrow(page), run: 0 }));
        }
        let result = (|| {
            let (bytes, runs) = self.page(decoding, page)?.payload();
            // reason: a Runs page's decode kept its runs' headers.
            let runs = runs.expect("a Runs page's headers");
            let count = runs.len();
            let low = partition(count, |middle| {
                let run = runs.get(middle).expect("the middle run exists").key_in(&bytes);
                match from {
                    Bound::Excluded(_) => run <= key,
                    Bound::Included(_) | Bound::Unbounded => run < key,
                }
            });
            // reason: a page whose every run is before `from` starts the walk at its last run,
            // which the walk passes to the next fenced page.
            let Some(last) = count.checked_sub(1) else { return Err(StoreError::MalformedPage) };
            Ok(Some(At { page: narrow(page), run: narrow(low.min(last)) }))
        })();
        result.map_err(|error| self.error(error))
    }

    /// The first run at or after `at` serving `lower..=block` or accepted by `stop`, with its
    /// version already chosen. Runs outside the window pass without loading their entries;
    /// whole pages outside it pass unread when their fences prove they cannot cross the bound.
    /// `bounds` belongs to one monotonic walk with the same window and `stop` predicate: it
    /// retains whether that page holds no accepted key, until the walk leaves it. `active`, when
    /// supplied, is checked before each page inspection, including unread pages.
    pub(crate) fn pass(
        &mut self,
        decoding: &mut Decoding,
        mut at: At,
        window: Window,
        stop: impl Fn(&[u8]) -> bool,
        bounds: &mut Option<(u32, bool)>,
        active: Option<&dyn Fn() -> bool>,
    ) -> Result<Option<Walked>, StoreError> {
        let result = (|| {
            loop {
                if active.is_some_and(|active| !active()) {
                    return Err(StoreError::QueryClosed);
                }
                if let ControlFlow::Break(found) =
                    self.pass_page(decoding, &mut at, window, &stop, bounds)?
                {
                    return Ok(found);
                }
            }
        })();
        result.map_err(|error| self.error(error))
    }

    /// What a pass does at the page `at` names: breaks with the run it serves or the end of the
    /// walk, or moves `at` to the next fenced page.
    fn pass_page(
        &mut self,
        decoding: &mut Decoding,
        at: &mut At,
        window: Window,
        stop: &impl Fn(&[u8]) -> bool,
        bounds: &mut Option<(u32, bool)>,
    ) -> Result<ControlFlow<Option<Walked>>, StoreError> {
        let Window { lower, block } = window;
        let base = self.descriptor.domain.first;
        let (page, first) = (widen(at.page), widen(at.run));
        let known = match *bounds {
            Some((previous, within)) if previous == at.page => Some(within),
            Some(_) | None => None,
        };
        if known.is_none() {
            crate::probe::count(crate::probe::Site::PassPageInspected, 1);
            match self.skip(page, window, stop) {
                Skip::To(next) => {
                    *at = At { page: narrow(next), run: 0 };
                    return Ok(ControlFlow::Continue(()));
                }
                Skip::End => return Ok(ControlFlow::Break(None)),
                Skip::Read => {}
            }
            if self.index.part(page) != Part::Runs {
                return self
                    .walk(decoding, *at, block)
                    .map(|walked| ControlFlow::Break(Some(walked)));
            }
        }
        let (bytes, runs) = self.page(decoding, page)?.payload();
        // reason: a Runs page's decode kept its nonempty run table and checked headers.
        let runs = runs.expect("a Runs page's headers");
        let within = match known {
            Some(within) => within,
            None => {
                let last = runs.last().expect("a nonempty run table");
                let within = !stop(last.key_in(&bytes));
                *bounds = Some((at.page, within));
                within
            }
        };
        for (run, header) in runs.iter().enumerate().skip(first) {
            let stopped = !within && stop(header.key_in(&bytes));
            let inline = match header.arrays {
                Some(_) => None,
                None => {
                    let reach = if stopped { Reach::Stopped } else { Reach::Before };
                    inline_in(header, &bytes, base, window, reach)
                }
            };
            if header.arrays.is_none()
                && !stopped
                && inline.is_none_or(|(_, written)| written < lower)
            {
                continue;
            }
            // reason: the run came from this checked page's own table.
            let mut loaded =
                self.load_run(page, run, bytes, &runs).expect("the run is in the checked table");
            let chosen = match header.arrays {
                Some(_) => self.pick(decoding, &mut loaded, block)?,
                None => inline.map(|(version, written)| (Version::Inline(version), written)),
            };
            let chosen = self.with_payload(&loaded, chosen.as_ref())?;
            let next = loaded.next;
            return Ok(ControlFlow::Break(Some(Walked { loaded, chosen, next })));
        }
        let Some(next) = self.index.next_fenced(page) else { return Ok(ControlFlow::Break(None)) };
        *at = At { page: narrow(next), run: 0 };
        Ok(ControlFlow::Continue(()))
    }

    /// Whether a pass skips the unread page `page`: the following fence, or the region's last key
    /// on the final page, proves that passing a page outside the window cannot cross the key
    /// bound.
    fn skip(&self, page: usize, window: Window, stop: &impl Fn(&[u8]) -> bool) -> Skip {
        let Window { lower, block } = window;
        let (first_block, last_block) = self.index.blocks(page);
        if first_block <= block && last_block >= lower {
            return Skip::Read;
        }
        match self.index.next_fenced(page) {
            Some(next) if self.index.fence(next).is_some_and(|fence| !stop(fence)) => {
                Skip::To(next)
            }
            None if !stop(self.index.last()) => Skip::End,
            Some(_) | None => Skip::Read,
        }
    }

    /// `chosen` with the native payload length of its version in `loaded`.
    fn with_payload(
        &self,
        loaded: &Loaded,
        chosen: Option<&(Version, u32)>,
    ) -> Result<Option<(Version, u32, usize)>, StoreError> {
        let Some(&(version, written)) = chosen else { return Ok(None) };
        let payload = size(native_len(self.descriptor.kind, loaded.len(version)))?;
        Ok(Some((version, written, payload)))
    }

    /// The run at walk position `at` with its version at or before `block`, chosen from its entry
    /// and array places without decoding a value, and the walk's next position.
    pub(crate) fn walk(
        &mut self,
        decoding: &mut Decoding,
        at: At,
        block: u32,
    ) -> Result<Walked, StoreError> {
        let result = (|| {
            let found = self.load(decoding, widen(at.page), widen(at.run))?;
            let Some(mut loaded) = found else { return Err(StoreError::MalformedPage) };
            let chosen = self.pick(decoding, &mut loaded, block)?;
            let chosen = self.with_payload(&loaded, chosen.as_ref())?;
            let next = loaded.next;
            Ok(Walked { loaded, chosen, next })
        })();
        result.map_err(|error| self.error(error))
    }

    /// Resolves the arrays of `loaded`: its versions, inline and in arrays, in block order.
    fn versions_of(
        &mut self,
        decoding: &mut Decoding,
        loaded: &mut Loaded,
    ) -> Result<usize, StoreError> {
        match self.resolve(decoding, loaded) {
            Ok(()) => Ok(loaded.count()),
            Err(error) => Err(self.error(error)),
        }
    }

    /// Version `version` of `loaded`'s resolved versions: its block and whether it is a deletion.
    fn version_block(&self, loaded: &Loaded, version: usize) -> (u32, bool) {
        let domain = self.descriptor.domain;
        let at = loaded.at(version);
        (domain.first + loaded.offset(at, domain), loaded.len(at) == 0)
    }

    /// Version `version`'s native payload length of `loaded`'s resolved versions.
    fn version_payload(&self, loaded: &Loaded, version: usize) -> Result<usize, StoreError> {
        size(native_len(self.descriptor.kind, loaded.len(loaded.at(version))))
    }

    /// Version `version`'s row of `loaded`'s resolved versions within `allowance`, its native
    /// payload written once into the row's own buffer.
    fn version_row<R: crate::file::raw::StorageRow>(
        &mut self,
        decoding: &mut Decoding,
        loaded: &Loaded,
        version: usize,
        allowance: usize,
    ) -> Result<R, StoreError> {
        let (block, _) = self.version_block(loaded, version);
        let payload = self.version_payload(loaded, version)?;
        let at = loaded.at(version);
        let row = R::filled(loaded.key(), block, payload, allowance, |out| {
            self.native_into(decoding, loaded, at, out)
        })?;
        self.reads.logical_decodes += 1;
        Ok(row)
    }

    /// Resolves the arrays of the run `walked` reached: its versions, inline and in arrays, in
    /// block order.
    pub(crate) fn walked_versions(
        &mut self,
        decoding: &mut Decoding,
        walked: &mut Walked,
    ) -> Result<usize, StoreError> {
        self.versions_of(decoding, &mut walked.loaded)
    }

    /// The first of the resolved versions of the run `walked` reached written at or after
    /// `block`.
    pub(crate) fn walked_from(&self, walked: &Walked, block: u32) -> usize {
        let domain = self.descriptor.domain;
        walked.loaded.from(u64::from(block.saturating_sub(domain.first)), domain)
    }

    /// The block of version `version` of the resolved versions of the run `walked` reached.
    pub(crate) fn walked_block(&self, walked: &Walked, version: usize) -> u32 {
        self.version_block(&walked.loaded, version).0
    }

    /// The native payload length of version `version` of the resolved versions of the run
    /// `walked` reached.
    pub(crate) fn walked_payload(
        &self,
        walked: &Walked,
        version: usize,
    ) -> Result<usize, StoreError> {
        self.version_payload(&walked.loaded, version)
    }

    /// Version `version`'s row of the resolved versions of the run `walked` reached, within
    /// `allowance`.
    pub(crate) fn walked_version<R: crate::file::raw::StorageRow>(
        &mut self,
        decoding: &mut Decoding,
        walked: &Walked,
        version: usize,
        allowance: usize,
    ) -> Result<R, StoreError> {
        self.version_row(decoding, &walked.loaded, version, allowance)
    }

    /// The row of the run `walked` reached, its chosen version's native payload written once
    /// into the row's own buffer within `allowance`.
    pub(crate) fn walked_row<R: crate::file::raw::StorageRow>(
        &mut self,
        decoding: &mut Decoding,
        walked: &Walked,
        allowance: usize,
    ) -> Result<R, StoreError> {
        // reason: a walked run's row is asked only for a run that chose a version.
        let (version, block, payload) = walked.chosen.expect("a walked run's version");
        let row = R::filled(walked.key(), block, payload, allowance, |out| {
            self.native_into(decoding, &walked.loaded, version, out)
        })?;
        self.reads.logical_decodes += 1;
        Ok(row)
    }

    /// The version at this position, sharing one decoded page where it contains the value.
    /// An array or a value spanning pages uses the reader's spare bytes and the normal decoder.
    pub(crate) fn walked_position(
        &mut self,
        decoding: &mut Decoding,
        walked: &Walked,
        spare: &mut Vec<u8>,
    ) -> Result<Option<WalkedBytes>, StoreError> {
        let (version, _, payload) = walked.chosen.expect("a walked run's version");
        if walked.loaded.len(version) == 0 {
            self.reads.logical_decodes += 1;
            return Ok(None);
        }
        if let Some(value) = self.shared_value(decoding, &walked.loaded, version)? {
            self.reads.logical_decodes += 1;
            return Ok(Some(value));
        }
        spare.clear();
        let Ok(()) = spare.try_reserve_exact(payload.saturating_sub(5)) else {
            return Err(StoreError::OutOfMemory);
        };
        Ok(self
            .walked_value(decoding, walked, spare)?
            .map(|hashed| WalkedBytes { bytes: Held::Owned(core::mem::take(spare)), hashed }))
    }

    /// The selected version borrowed from its current page, if its layout permits that.
    fn shared_value(
        &mut self,
        decoding: &mut Decoding,
        loaded: &Loaded,
        version: Version,
    ) -> Result<Option<WalkedBytes>, StoreError> {
        let Version::Inline(index) = version else { return Ok(None) };
        if let Values::Paged(first) = loaded.values {
            let span = loaded.inline_span(index).map_err(|error| self.error(error))?;
            if value_pages(first, span.start, span.end).len() != 1 {
                return Ok(None);
            }
        }
        let Held::Page { page, mut range } = self.held(decoding, loaded, version)? else {
            unreachable!("a single decoded page lends the selected payload")
        };
        let tag = page.get(range.start).copied().expect("a present storage value has a tag");
        range.start += 1;
        Ok(Some(WalkedBytes { bytes: Held::Page { page, range }, hashed: tag == 2 }))
    }

    /// The stored value of the version `walked` chose, written once into `out` after its
    /// existing bytes: whether it is hashed, `None` for a deletion.
    pub(crate) fn walked_value(
        &mut self,
        decoding: &mut Decoding,
        walked: &Walked,
        out: &mut Vec<u8>,
    ) -> Result<Option<bool>, StoreError> {
        // reason: a walked run's value is asked only for a run that chose a version.
        let (version, _, _) = walked.chosen.expect("a walked run's version");
        let mut hashed = false;
        let present = self.stored(decoding, &walked.loaded, version, out, |tag, _, _| {
            hashed = match tag {
                1 => false,
                2 => true,
                _ => return Err(StoreError::InvalidTag),
            };
            Ok(())
        })?;
        self.reads.logical_decodes += 1;
        Ok(if present { Some(hashed) } else { None })
    }

    /// The stored value of `key`'s one version, written at `block`, its tag first, passed to
    /// `read` borrowed from its decoded Runs page, or assembled when a long run's value spans
    /// value pages; `None` where the region holds no run of `key`. A run holding another version
    /// is refused: a key written in one block, as a block's body, holds one.
    pub(crate) fn written<T>(
        &mut self,
        decoding: &mut Decoding,
        key: &[u8],
        block: u32,
        read: impl FnOnce(&[u8]) -> Result<T, StoreError>,
    ) -> Result<Option<T>, StoreError> {
        let held = (|| {
            let Some(loaded) = self.find(decoding, key)? else { return Ok(None) };
            self.once(&loaded.header, loaded.held.bytes(), block)?;
            let held = self.held(decoding, &loaded, Version::Inline(0))?;
            if !matches!(held.bytes().first(), Some(1 | 2)) {
                return Err(StoreError::InvalidTag);
            }
            Ok(Some(held))
        })()
        .map_err(|error| self.error(error))?;
        let Some(held) = held else { return Ok(None) };
        self.reads.logical_decodes += 1;
        read(held.bytes()).map(Some).map_err(|error| self.error(error))
    }

    /// Refuses a run whose versions are not one inline version written at `block`.
    fn once(&self, header: &Header, bytes: &[u8], block: u32) -> Result<(), StoreError> {
        let domain = self.descriptor.domain;
        let single = header.arrays.is_none() && header.count == 1;
        if single && block.checked_sub(domain.first) == Some(header.block(bytes, 0)) {
            Ok(())
        } else {
            Err(StoreError::MalformedPage)
        }
    }

    pub(crate) fn runs(&mut self, from: &Bound<&[u8]>) -> RunCursor<'_, 'file> {
        let start = match *from {
            Bound::Unbounded => None,
            Bound::Included(key) | Bound::Excluded(key) => self.index.seek(key),
        };
        let past = self.past(from);
        let from = match *from {
            Bound::Unbounded => Bound::Unbounded,
            Bound::Included(key) => Bound::Included(Vec::from(key)),
            Bound::Excluded(key) => Bound::Excluded(Vec::from(key)),
        };
        let next = if self.index.len() != 0 && !past {
            let page = match start {
                Some(page) => page,
                None => self.index.first_fenced(),
            };
            Some(At { page: narrow(page), run: 0 })
        } else {
            None
        };
        RunCursor { pages: self, decoding: Decoding::default(), next, from }
    }

    /// Calls `add(block, 1)` per version, from entry headers and array pages.
    pub(crate) fn logical_counts(
        &mut self,
        mut add: impl FnMut(u32, u32) -> Result<(), StoreError>,
    ) -> Result<(), StoreError> {
        crate::probe::reach(crate::probe::Site::LogicalWalked(crate::probe::Seen(self)));
        let mut runs = self.runs(&Bound::Unbounded);
        while let Some(mut run) = runs.next()? {
            for version in 0..run.versions()? {
                add(run.block(version).0, 1)?;
            }
        }
        Ok(())
    }

    /// Part `part` of the stored value `span` of a long run whose value pages start at `first`.
    fn paged_part(
        &mut self,
        decoding: &mut Decoding,
        first: u32,
        span: core::ops::Range<usize>,
        part: usize,
    ) -> Result<Option<Share>, StoreError> {
        let core::ops::Range { start, end } = span;
        let from = ((start / PAGE + part) * PAGE).max(start);
        let to = ((start / PAGE + part + 1) * PAGE).min(end);
        if from >= to {
            return Ok(None);
        }
        let page = self.page(decoding, widen(first) + from / PAGE)?.payload().0;
        let skip = from % PAGE;
        if page.len() < skip + (to - from) {
            return Err(StoreError::MalformedPage);
        }
        Ok(Some(Share { page, range: skip..skip + (to - from) }))
    }

    /// The stored value `span` of a long run whose value pages start at `first`: a share of its
    /// page, or its bytes assembled from the pages it spans.
    fn paged_held(
        &mut self,
        decoding: &mut Decoding,
        first: u32,
        span: core::ops::Range<usize>,
    ) -> Result<Held, StoreError> {
        let core::ops::Range { start, end } = span;
        if start == end {
            return Ok(Held::Owned(Vec::new()));
        }
        let pages = value_pages(first, start, end);
        if pages.len() == 1 {
            let page = self.page(decoding, pages.start)?.payload().0;
            let skip = start % PAGE;
            if page.len() < skip + end - start {
                return Err(StoreError::MalformedPage);
            }
            return Ok(Held::Page { page, range: skip..skip + end - start });
        }
        let mut out = Vec::new();
        let Ok(()) = out.try_reserve_exact(end - start) else {
            return Err(StoreError::OutOfMemory);
        };
        self.copy_value(decoding, pages, start, end, |part| {
            out.extend_from_slice(part);
            Ok(())
        })?;
        Ok(Held::Owned(out))
    }

    /// Version `version`'s value bytes in the entry `loaded`.
    fn held(
        &mut self,
        decoding: &mut Decoding,
        loaded: &Loaded,
        version: Version,
    ) -> Result<Held, StoreError> {
        let result = (|| {
            let version = match version {
                Version::Inline(version) => version,
                Version::Array { array, index } => {
                    let resolved = *loaded.resolved(array);
                    let page = self.array_page(decoding, widen(resolved.page))?;
                    let (start, end) = resolved.bytes;
                    let bytes = array_in(&page, start, end);
                    let mut out = Vec::new();
                    let Ok(()) = out.try_reserve_exact(widen(resolved.layout.len) + 1) else {
                        return Err(StoreError::OutOfMemory);
                    };
                    out.push(resolved.layout.tag);
                    resolved.layout.value(bytes, index, &mut out);
                    return Ok(Held::Owned(out));
                }
            };
            let core::ops::Range { start, end } = loaded.inline_span(version)?;
            let held = match loaded.values {
                Values::Inline(values) => match &loaded.held {
                    Held::Page { page, range } => {
                        let at = range.start + values;
                        Held::Page { page: Arc::clone(page), range: at + start..at + end }
                    }
                    Held::Owned(_) => unreachable!("an inline run's bytes are one page's"),
                },
                Values::Paged(first) => self.paged_held(decoding, first, start..end)?,
            };
            if let Some(&tag) = held.bytes().first()
                && !matches!(tag, 1 | 2)
            {
                return Err(StoreError::InvalidTag);
            }
            Ok(held)
        })();
        result.map_err(|error| self.error(error))
    }

    /// Passes the parts of a long run's value bytes `start..end` on value pages `pages` to
    /// `copy` in order, reading and decoding each page only as its part is copied, so beside
    /// what `copy` fills only one page's frame and decoded bytes are live.
    fn copy_value(
        &mut self,
        decoding: &mut Decoding,
        pages: core::ops::Range<usize>,
        start: usize,
        end: usize,
        mut copy: impl FnMut(&[u8]) -> Result<(), StoreError>,
    ) -> Result<(), StoreError> {
        let mut at = start;
        for page in pages {
            let page = self.page(decoding, page)?.payload().0;
            let from = if at == start { start % PAGE } else { 0 };
            let to = page.len().min(from + (end - at));
            let Some(part) = page.get(from..to) else { return Err(StoreError::MalformedPage) };
            at += part.len();
            copy(part)?;
        }
        if at != end {
            return Err(StoreError::MalformedPage);
        }
        Ok(())
    }

    /// Appends `version`'s native storage payload in the entry `loaded` to `out`, whose capacity
    /// the caller reserved for it: a long run's value is copied from each of its pages as that
    /// page decodes, so the read holds the payload and one page, and an array's version is
    /// assembled from its array page.
    fn native_into(
        &mut self,
        decoding: &mut Decoding,
        loaded: &Loaded,
        version: Version,
        out: &mut Vec<u8>,
    ) -> Result<(), StoreError> {
        let kind = self.descriptor.kind;
        if !self
            .stored(decoding, loaded, version, out, |tag, len, out| head(kind, tag, len, out))?
        {
            empty(kind, out).map_err(|error| self.error(error))?;
        }
        Ok(())
    }

    /// Appends `version`'s stored value bytes to `out`, preceded by what `head` writes from its
    /// tag and length; false for an empty stored value, a deletion, which appends nothing.
    fn stored(
        &mut self,
        decoding: &mut Decoding,
        loaded: &Loaded,
        version: Version,
        out: &mut Vec<u8>,
        head: impl FnOnce(u8, usize, &mut Vec<u8>) -> Result<(), StoreError>,
    ) -> Result<bool, StoreError> {
        let result = (|| {
            let version = match version {
                Version::Inline(version) => version,
                Version::Array { array, index } => {
                    let resolved = *loaded.resolved(array);
                    let page = self.array_page(decoding, widen(resolved.page))?;
                    let (start, end) = resolved.bytes;
                    let bytes = array_in(&page, start, end);
                    let layout = resolved.layout;
                    head(layout.tag, widen(layout.len), out)?;
                    layout.value(bytes, index, out);
                    return Ok(true);
                }
            };
            let bytes = loaded.held.bytes();
            let core::ops::Range { start, end } = loaded.inline_span(version)?;
            if start == end {
                return Ok(false);
            }
            match loaded.values {
                Values::Inline(values) => {
                    let value = bytes
                        .get(values + start..values + end)
                        .expect("a checked run's value lies inside its page");
                    let split = value.split_first();
                    let Some((&tag, rest)) = split else { return Err(StoreError::InvalidTag) };
                    head(tag, rest.len(), out)?;
                    out.extend_from_slice(rest);
                }
                Values::Paged(first) => {
                    self.paged_stored(decoding, first, start..end, head, out)?
                }
            }
            Ok(true)
        })();
        result.map_err(|error| self.error(error))
    }

    /// Appends the stored value `span` of a long run whose value pages start at `first` to
    /// `out`, preceded by what `head` writes from its tag and length.
    fn paged_stored(
        &mut self,
        decoding: &mut Decoding,
        first: u32,
        span: core::ops::Range<usize>,
        head: impl FnOnce(u8, usize, &mut Vec<u8>) -> Result<(), StoreError>,
        out: &mut Vec<u8>,
    ) -> Result<(), StoreError> {
        let core::ops::Range { start, end } = span;
        let mut head = Some(head);
        self.copy_value(decoding, value_pages(first, start, end), start, end, |part| {
            let part = match head.take() {
                None => part,
                Some(head) => {
                    let split = part.split_first();
                    let Some((&tag, rest)) = split else { return Err(StoreError::MalformedPage) };
                    head(tag, end - start - 1, out)?;
                    rest
                }
            };
            out.extend_from_slice(part);
            Ok(())
        })
    }

    /// Appends an array version's native storage payload to `out`.
    fn array_native(
        &mut self,
        decoding: &mut Decoding,
        direct: &Direct,
        out: &mut Vec<u8>,
    ) -> Result<(), StoreError> {
        let page = self.array_page(decoding, widen(direct.page))?;
        let (start, end) = direct.bytes;
        let bytes = array_in(&page, start, end);
        let layout = direct.layout;
        head(self.descriptor.kind, layout.tag, widen(layout.len), out)?;
        layout.value(bytes, direct.index, out);
        Ok(())
    }
}

/// The byte range of array `slot` in a decoded array page, refused past the page's table.
fn array_range(page: &[u8], slot: usize) -> Result<(usize, usize), StoreError> {
    let Ok(count) = table(page) else { return Err(StoreError::MalformedPage) };
    if slot >= count {
        return Err(StoreError::InvalidExtent);
    }
    let at = offset(page, slot);
    let end = if slot + 1 < count { offset(page, slot + 1) } else { page.len() };
    let table_end = 2 + 2 * count;
    let start_bad = (slot == 0 && at != table_end) || at < table_end;
    if start_bad || end <= at || end > page.len() {
        return Err(StoreError::MalformedPage);
    }
    Ok((at, end))
}

/// What a pass does at an unread page: go to the fenced page named, end the walk, or read it.
enum Skip {
    To(usize),
    End,
    Read,
}

/// Whether a pass has reached the key bound at a run.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Reach {
    /// The run's key is past the bound.
    Stopped,
    /// The bound is not reached.
    Before,
}

/// The inline version a window pass takes from a run without arrays in a region starting at
/// block `base`: the latest at or before the window's last block, unless the run is wholly
/// outside the window and the key bound is not reached.
fn inline_in(
    header: &Header,
    bytes: &[u8],
    base: u32,
    window: Window,
    reach: Reach,
) -> Option<(usize, u32)> {
    let Window { lower, block } = window;
    let offset = block.checked_sub(base)?;
    let last = header.count().checked_sub(1)?;
    let outside = header.block(bytes, 0) > offset || base + header.block(bytes, last) < lower;
    if reach == Reach::Before && outside {
        return None;
    }
    header.latest(bytes, offset).map(|version| (version, base + header.block(bytes, version)))
}

/// The blocks a window pass serves: a version at or before `block` written at or after `lower`.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Window {
    /// The first block whose versions the pass serves.
    pub lower: u32,
    /// The block the pass reads at.
    pub block: u32,
}

/// A selected run's exact key through its decoded header.
pub(crate) struct WalkedKey {
    header: Held,
    range: core::ops::Range<usize>,
}

impl WalkedKey {
    /// Lends the same key until the selected position is dropped.
    pub(crate) fn key(&self) -> &[u8] {
        self.header.bytes().get(self.range.clone()).expect("a checked key lies inside its header")
    }
}

/// A run a key-order walk reached: its entry, its key borrowed from its decoded page, the
/// version at or before the walk's block with its block and native payload length, chosen
/// without decoding a value, and the walk's next position.
pub(crate) struct Walked {
    loaded: Loaded,
    chosen: Option<(Version, u32, usize)>,
    next: Option<At>,
}

impl Walked {
    /// The walk's next position.
    pub(crate) const fn next(&self) -> Option<At> {
        self.next
    }

    pub(crate) fn key(&self) -> &[u8] {
        self.loaded.key()
    }

    /// Gives the position the key without retaining the run's version selectors.
    pub(crate) fn into_key(self) -> WalkedKey {
        WalkedKey { header: self.loaded.held, range: self.loaded.header.key() }
    }

    /// The block and native payload length of the version the walk chose, if any.
    pub(crate) fn chosen(&self) -> Option<(u32, usize)> {
        self.chosen.map(|(_, block, payload)| (block, payload))
    }

    /// The bytes this run keeps alive: its arrays and its decoded page or assembled header, the
    /// page counted once for runs that follow `previous` on the same page.
    pub(crate) fn workspace(&self, previous: Option<&Self>) -> usize {
        let shared = match (&self.loaded.held, previous.map(|previous| &previous.loaded.held)) {
            (Held::Page { page, range: _ }, Some(Held::Page { page: before, range: _ })) => {
                Arc::ptr_eq(page, before)
            }
            (Held::Page { page: _, range: _ } | Held::Owned(_), _) => false,
        };
        let held = if shared { 0 } else { self.loaded.held.len() };
        self.loaded.arrays.capacity() * size_of::<Array>() + held
    }
}

/// A key's version [`Pages::select`] chose: where it is, its block and its native payload
/// length.
pub(crate) struct Selected {
    chosen: Chosen,
    block: u32,
    payload: usize,
}

impl Selected {
    /// The block of the chosen version.
    pub(crate) const fn block(&self) -> u32 {
        self.block
    }

    /// The native payload length of the chosen version.
    pub(crate) const fn payload(&self) -> usize {
        self.payload
    }
}

/// A chosen version: in its entry, or in an array read without its entry.
#[expect(
    clippy::large_enum_variant,
    reason = "a warm read allocates only the value it returns, which a boxed entry breaks"
)]
enum Chosen {
    Entry { loaded: Loaded, version: Version },
    Array(Direct),
}

/// An array version read through its place alone: its array page, the array's bytes there, its
/// layout and the version's index.
#[derive(Clone, Copy)]
struct Direct {
    page: u32,
    bytes: (u16, u16),
    layout: Layout,
    index: u32,
}

/// An entry's parsed header and arrays, where its bytes are and the walk's next position.
#[derive(Debug, Clone)]
struct Loaded {
    at: At,
    held: Held,
    header: Header,
    arrays: Vec<Array>,
    values: Values,
    next: Option<At>,
}

// reason: loaded entries are stored in bulk; the bound catches a field that grows one past a cache's worth.
const _: () = assert!(size_of::<Loaded>() <= 512);

impl Loaded {
    /// The inline version's byte range in the run's value area, including its tag.
    fn inline_span(&self, version: usize) -> Result<core::ops::Range<usize>, StoreError> {
        let bytes = self.held.bytes();
        let start = size(self.header.start(bytes, version))?;
        let end = size(self.header.end(bytes, version))?;
        Ok(start..end)
    }

    fn key(&self) -> &[u8] {
        self.header.key_in(self.held.bytes())
    }

    fn array(&self, array: usize) -> &Array {
        self.arrays.get(array).expect("the entry names the array")
    }

    /// Version `version`'s block offset in the region over `domain` and value length, a
    /// deletion's zero.
    fn version(&self, version: usize, domain: Domain) -> (u32, u64) {
        crate::probe::count(crate::probe::Site::KeyVersionWalked, 1);
        let at = self.at(version);
        (self.offset(at, domain), self.len(at))
    }

    /// The first version whose block offset is not below `offset`.
    fn from(&self, offset: u64, domain: Domain) -> usize {
        partition(self.count(), |version| {
            crate::probe::count(crate::probe::Site::KeyVersionWalked, 1);
            u64::from(self.offset(self.at(version), domain)) < offset
        })
    }

    fn changed(
        &self,
        pages: &mut Pages<'_>,
        decoding: &mut Decoding,
        blocks: &RangeInclusive<u32>,
    ) -> Result<bool, StoreError> {
        let domain = pages.descriptor().domain;
        let (low, high) = ((*blocks.start()).max(domain.first), (*blocks.end()).min(domain.last));
        if low > high {
            return Ok(false);
        }
        let header = &self.header;
        let bytes = self.held.bytes();
        let version = header.from(bytes, low - domain.first);
        let inline = if version < header.count() {
            crate::probe::count(crate::probe::Site::KeyVersionWalked, 1);
            header.block(bytes, version) <= high - domain.first
        } else {
            false
        };
        if inline {
            return Ok(true);
        }
        let skipped = self.arrays.partition_point(|array| {
            segment_start(domain, array.place.segment) + u32::from(array.place.last) < low
        });
        for array in self.arrays.iter().skip(skipped) {
            let place = array.place;
            let start = segment_start(domain, place.segment);
            let (first, last) = (start + u32::from(place.first), start + u32::from(place.last));
            if first > high {
                break;
            }
            crate::probe::count(crate::probe::Site::KeyVersionWalked, 1);
            if place.full || low <= first || high >= last {
                let checked = match pages.arrays.as_ref() {
                    Some(arrays) => arrays.page(place),
                    None => Err(slot_error()),
                };
                let _ = checked.map_err(|error| pages.error(error))?;
                return Ok(true);
            }
            let bitmap = pages.array_blocks(decoding, place)?;
            // reason: a window crossing either known endpoint returned above, so both shifts
            // stay within this segment.
            let mask = u32::MAX.unbounded_shl(low - start)
                & u32::MAX.unbounded_shr(SEGMENT - 1 - (high - start));
            if bitmap & mask != 0 {
                return Ok(true);
            }
        }
        Ok(false)
    }

    fn resolved(&self, array: usize) -> &Resolved {
        // reason: walks resolve every array when they load an entry, and selection the one it
        // reads.
        self.array(array).resolved.as_ref().expect("a walk resolves the arrays it reads")
    }

    /// The entry's versions, inline and in its resolved arrays.
    fn count(&self) -> usize {
        self.header.count()
            + (0..self.arrays.len())
                .map(|array| widen(self.resolved(array).layout.versions()))
                .sum::<usize>()
    }

    /// Version `version` of the entry's versions in block order.
    fn at(&self, version: usize) -> Version {
        let after = self
            .arrays
            .partition_point(|array| array.resolved.is_some_and(|slot| slot.before <= version));
        let Some(array) = after.checked_sub(1) else { return Version::Inline(version) };
        let resolved = self.resolved(array);
        let versions = widen(resolved.layout.versions());
        match version - resolved.before {
            index if index < versions => Version::Array { array, index: narrow(index) },
            index => Version::Inline(resolved.inline_before + index - versions),
        }
    }

    /// The block offset of `version` in the region over `domain`.
    fn offset(&self, version: Version, domain: Domain) -> u32 {
        match version {
            Version::Inline(version) => self.header.block(self.held.bytes(), version),
            Version::Array { array, index } => {
                segment_start(domain, self.array(array).place.segment)
                    + self.resolved(array).layout.offset(index)
                    - domain.first
            }
        }
    }

    /// `version`'s value length, tag included; a deletion's is zero.
    fn len(&self, version: Version) -> u64 {
        match version {
            Version::Inline(version) => {
                let bytes = self.held.bytes();
                self.header.end(bytes, version) - self.header.start(bytes, version)
            }
            Version::Array { array, index: _ } => {
                u64::from(self.array(array).resolved_layout().len) + 1
            }
        }
    }
}

impl Array {
    fn resolved_layout(&self) -> Layout {
        // reason: a version names only a resolved array.
        self.resolved.expect("a version names a resolved array").layout
    }
}

/// One run: its key, its versions' blocks and deletions, and access to each value.
pub(crate) struct Run<'pages, 'file> {
    pages: &'pages mut Pages<'file>,
    decoding: &'pages mut Decoding,
    loaded: Loaded,
}

/// The place of `array` with its first and last block in a region over `domain`.
fn array_span(domain: Domain, array: &Array) -> (Place, u32, u32) {
    let start = segment_start(domain, array.place.segment);
    (array.place, start + u32::from(array.place.first), start + u32::from(array.place.last))
}

impl Run<'_, '_> {
    pub(crate) fn key(&self) -> &[u8] {
        self.loaded.key()
    }

    /// The entry's versions, inline and in arrays. Key work reads a run without its arrays, so
    /// this first resolves them, decoding their pages.
    pub(crate) fn versions(&mut self) -> Result<usize, StoreError> {
        self.pages.versions_of(self.decoding, &mut self.loaded)
    }

    /// The entry's arrays in segment order and the first and last block of its inline run, from
    /// its Keys entry alone: what a key index records of it.
    pub(crate) fn places(&self) -> (impl Iterator<Item = (Place, u32, u32)>, Option<(u32, u32)>) {
        let domain = self.pages.descriptor.domain;
        let header = &self.loaded.header;
        let bytes = self.loaded.held.bytes();
        let inline = header.count().checked_sub(1).map(|last| {
            (domain.first + header.block(bytes, 0), domain.first + header.block(bytes, last))
        });
        let arrays = self.loaded.arrays.iter().map(move |array| array_span(domain, array));
        (arrays, inline)
    }

    /// Version `version`'s row within `allowance`, its native payload written once into the
    /// row's own buffer, once [`Run::versions`] resolved the entry's arrays.
    pub(crate) fn row<R: crate::file::raw::StorageRow>(
        &mut self,
        version: usize,
        allowance: usize,
    ) -> Result<R, StoreError> {
        self.pages.version_row(self.decoding, &self.loaded, version, allowance)
    }

    /// Version `version`'s native payload length, once [`Run::versions`] resolved the entry's
    /// arrays.
    pub(crate) fn payload(&self, version: usize) -> Result<usize, StoreError> {
        self.pages.version_payload(&self.loaded, version)
    }

    /// Version `version`'s absolute block and whether it is a deletion, once
    /// [`Run::versions`] resolved the entry's arrays.
    pub(crate) fn block(&self, version: usize) -> (u32, bool) {
        self.pages.version_block(&self.loaded, version)
    }

    /// Where this run is in the region's walk, which a key index place names.
    pub(crate) fn at(&self) -> At {
        self.loaded.at
    }

    /// The entry's inline versions, without its arrays.
    pub(crate) fn inline(&self) -> usize {
        self.loaded.header.count()
    }

    /// Inline version `version`'s block and its stored value's length, its tag included, zero
    /// for a deletion.
    pub(crate) fn inline_version(&self, version: usize) -> (u32, u64) {
        let bytes = self.loaded.held.bytes();
        let header = &self.loaded.header;
        (
            self.pages.descriptor.domain.first + header.block(bytes, version),
            header.end(bytes, version) - header.start(bytes, version),
        )
    }

    /// Part `part` of inline version `version`'s stored value, its tag first: the share of one
    /// page, so a value spanning value pages is read one page at a time; `None` past its last.
    pub(crate) fn inline_part(
        &mut self,
        version: usize,
        part: usize,
    ) -> Result<Option<Share>, StoreError> {
        let result = (|| {
            let bytes = self.loaded.held.bytes();
            let header = &self.loaded.header;
            let (start, end) =
                (size(header.start(bytes, version))?, size(header.end(bytes, version))?);
            let found = match self.loaded.values {
                Values::Inline(_) if part > 0 => None,
                Values::Inline(values) => match &self.loaded.held {
                    Held::Page { page, range } => {
                        let at = range.start + values;
                        Some(Share { page: Arc::clone(page), range: at + start..at + end })
                    }
                    Held::Owned(_) => unreachable!("an inline run's bytes are one page's"),
                },
                Values::Paged(first) => {
                    self.pages.paged_part(self.decoding, first, start..end, part)?
                }
            };
            let found = found.filter(|share| !share.range.is_empty());
            if let Some(share) = &found
                && part == 0
                && !matches!(share.page.get(share.range.start), Some(1 | 2))
            {
                return Err(StoreError::InvalidTag);
            }
            Ok(found)
        })();
        result.map_err(|error| self.pages.error(error))
    }
}

/// The value pages holding a long run's value bytes `start..end`, its first value page `first`.
fn value_pages(first: u32, start: usize, end: usize) -> core::ops::Range<usize> {
    let first = widen(first);
    first + start / PAGE..first + (end - 1) / PAGE + 1
}

/// The bytes `start..end` of an array in its decoded array `page`.
fn array_in(page: &[u8], start: u16, end: u16) -> &[u8] {
    page.get(usize::from(start)..usize::from(end)).expect("a resolved array lies inside its page")
}

/// Runs in key order from a bound, page by page, decoding with the one [`Decoding`] it owns.
pub(crate) struct RunCursor<'pages, 'file> {
    pages: &'pages mut Pages<'file>,
    decoding: Decoding,
    next: Option<At>,
    from: Bound<Vec<u8>>,
}

impl<'file> RunCursor<'_, 'file> {
    /// The next run: key, version blocks with deletions, and value access.
    pub(crate) fn next(&mut self) -> Result<Option<Run<'_, 'file>>, StoreError> {
        loop {
            let Some(at) = self.next else { return Ok(None) };
            let loaded = match self.pages.load(&mut self.decoding, widen(at.page), widen(at.run)) {
                Ok(Some(loaded)) => loaded,
                Ok(None) => return Err(self.pages.error(StoreError::MalformedPage)),
                Err(error) => return Err(self.pages.error(error)),
            };
            self.next = loaded.next;
            let key = loaded.key();
            let before = match &self.from {
                Bound::Unbounded => false,
                Bound::Included(from) => key < from.as_slice(),
                Bound::Excluded(from) => key <= from.as_slice(),
            };
            if before {
                continue;
            }
            self.from = Bound::Unbounded;
            return Ok(Some(Run { pages: self.pages, decoding: &mut self.decoding, loaded }));
        }
    }
}
