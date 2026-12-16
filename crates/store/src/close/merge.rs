use core::cmp::{Ordering, Reverse};
use core::ops::RangeInclusive;
use std::collections::{BTreeMap, BinaryHeap, btree_map};

use shukuzo_core::merkle::Entry;

use crate::StoreError;
use crate::file::{self, raw};
use crate::pin::Pin;

struct Head {
    row: file::Row,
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
            .then(self.input.cmp(&other.input))
    }
}

const _: () = assert!(
    size_of::<Input<'_>>()
        == size_of::<raw::paged::rows::KeyRows<'_>>() + size_of::<std::vec::IntoIter<file::Row>>(),
    "a merge input holds one key reader and its current page"
);

struct Input<'pin> {
    rows: raw::paged::rows::KeyRows<'pin>,
    page: std::vec::IntoIter<file::Row>,
}

/// A file range's segments and their pins by first block, which the indexed places name.
pub(crate) struct Segments<'pin> {
    pub index: crate::state::index::Index,
    pub pins: BTreeMap<u32, Pin<'pin>>,
}

impl Segments<'_> {
    pub(crate) fn is_empty(&self, entry: &Entry) -> Result<bool, StoreError> {
        let keyless = self.index.keys(entry).is_none_or(rpds::RedBlackTreeMap::is_empty);
        // reason: the key index names every kept segment's keys; a kept segment it names
        // none of would write no region and stay in the catalogue.
        if keyless && !self.pins.is_empty() {
            return Err(StoreError::MissingRecord);
        }
        Ok(keyless)
    }
}

/// One entry's region of a file range, merged from its kept segments through their key index.
/// Each key's places are read in segment order, each segment through its own reader: an array
/// place names its array, and an inline place's versions stream from its segment's Keys entry, a
/// page at a time.
pub(crate) struct Merged<'segments> {
    pub segments: &'segments Segments<'segments>,
    pub entry: &'segments Entry,
    /// The region's first block.
    pub from: u32,
    /// What each segment reader and one built row may hold.
    pub allowance: usize,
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
    pub(crate) fn reader<F: FnOnce() -> Result<raw::Pages<'pin>, StoreError>>(
        &mut self,
        segment: u32,
        open: F,
    ) -> Result<(&mut raw::Pages<'pin>, &mut raw::paged::Decoding), StoreError> {
        let pages = match self.pages.entry(segment) {
            btree_map::Entry::Occupied(held) => held.into_mut(),
            btree_map::Entry::Vacant(vacant) => vacant.insert(open()?),
        };
        Ok((pages, &mut self.decoding))
    }
}

impl<'segments> Merged<'segments> {
    /// Sends the present blocks of a kept array to the merge.
    fn array_place(
        &self,
        readers: &mut Readers<'segments>,
        pin: &'segments Pin<'segments>,
        place: &crate::state::index::KeyLocation,
        array: raw::paged::Place,
        merging: &mut raw::paged::Merging<'_, '_>,
    ) -> Result<(), StoreError> {
        let segment = raw::paged::SEGMENT;
        let start = (place.segment / segment + array.segment) * segment;
        let present = if array.full {
            u32::MAX
        } else {
            let (pages, decoding) = readers.reader(place.segment, || pin.raw(self.allowance))?;
            pages.array_blocks(decoding, array)?
        };
        merging.array(start / segment - self.from / segment, array.slot, present)
    }

    /// One key's inline versions in a kept segment, streamed to `merging` a page at a time.
    fn inline_place(
        &self,
        readers: &mut Readers<'segments>,
        pin: &'segments Pin<'segments>,
        place: &crate::state::index::KeyLocation,
        merging: &mut raw::paged::Merging<'_, '_>,
    ) -> Result<(), StoreError> {
        let (pages, decoding) = readers.reader(place.segment, || pin.raw(self.allowance))?;
        let mut run = pages.run_at(decoding, place.at)?;
        for version in 0..run.inline() {
            let (block, len) = run.inline_version(version);
            merging.version(block, len)?;
            let mut part = 0;
            // Bound: take one share per part until the version ends or a read or write fails.
            while let Some(share) = run.inline_part(version, part)? {
                // reason: a share's range lies within its page.
                merging.part(share.page.get(share.range).expect("a share lies within its page"))?;
                part += 1;
            }
        }
        Ok(())
    }

    fn place(
        &self,
        readers: &mut Readers<'segments>,
        place: &crate::state::index::KeyLocation,
        merging: &mut raw::paged::Merging<'_, '_>,
    ) -> Result<(), StoreError> {
        let Some(pin) = self.segments.pins.get(&place.segment) else {
            return Err(StoreError::MissingSegment { block: place.segment });
        };
        match place.array {
            Some(array) => self.array_place(readers, pin, place, array, merging),
            None => self.inline_place(readers, pin, place, merging),
        }
    }
}

impl Merged<'_> {
    /// Copies each kept segment's array pages in segment order. A segment's arrays name its
    /// file range segment alone: a kept segment with arrays shares its blocks' segment with no
    /// other kept segment of its entry, as generations end at segment boundaries.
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

    /// Streams each key's versions from the kept segments to `merging`, in key order.
    pub(crate) fn entries(
        &self,
        merging: &mut raw::paged::Merging<'_, '_>,
    ) -> Result<(), StoreError> {
        let mut readers = Readers::default();
        let Some(keys) = self.segments.index.keys(self.entry) else { return Ok(()) };
        for (key, places) in keys.iter() {
            merging.key(key)?;
            for place in places.iter() {
                self.place(&mut readers, place, merging)?;
            }
        }
        Ok(())
    }
}

pub(crate) struct Merge<'pin> {
    inputs: Vec<Input<'pin>>,
    heads: BinaryHeap<Reverse<Head>>,
    pending: Option<usize>,
    allowance: usize,
}

impl<'pin> Merge<'pin> {
    /// Merges each pin's rows within its window, in key and block order.
    pub(crate) fn files(
        pins: &'pin [(RangeInclusive<u32>, Pin<'_>)],
        allowance: usize,
    ) -> Result<Self, StoreError> {
        let mut inputs = Vec::with_capacity(pins.len());
        for (window, pin) in pins {
            inputs.push(Input {
                rows: pin.scan_keys(allowance, window.clone(), None)?,
                page: Vec::new().into_iter(),
            });
        }
        let heads = BinaryHeap::with_capacity(inputs.len());
        let mut merge = Self { inputs, heads, pending: None, allowance };
        for input in 0..merge.inputs.len() {
            merge.push(input)?;
        }
        Ok(merge)
    }

    fn push(&mut self, input: usize) -> Result<(), StoreError> {
        let source = self.inputs.get_mut(input).expect("the input index is below the input count");
        // Bound: consume a row or load the next page until a row, EOF or an error.
        loop {
            if let Some(row) = source.page.next() {
                self.heads.push(Reverse(Head { row, input }));
                return Ok(());
            }
            source.page = match source.rows.read(self.allowance)? {
                Some(page) => page.into_iter(),
                None => return Ok(()),
            };
        }
    }
}

impl Iterator for Merge<'_> {
    type Item = Result<file::Row, StoreError>;
    fn next(&mut self) -> Option<Self::Item> {
        if let Some(input) = self.pending.take()
            && let Err(error) = self.push(input)
        {
            return Some(Err(error));
        }
        let Reverse(head) = self.heads.pop()?;
        self.pending = Some(head.input);
        Some(Ok(head.row))
    }
}

#[cfg(test)]
mod tests {
    use core::ops::RangeInclusive;

    use shukuzo_core::merkle::{Entry, StorageBytes};

    use crate::Store;
    use crate::close::merge::Merge;
    use crate::file::{self, Kind, Range, raw};
    use crate::pin::Pin;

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
        let allowance = pins
            .iter()
            .map(|(_, pin)| {
                let (bounds, bytes) = pin.row_bounds(None).unwrap();
                bounds.maximum.max(bounds.page).max(bytes)
            })
            .max()
            .unwrap();
        let mut merge = Merge::files(pins, allowance).unwrap();
        merge.by_ref().collect::<Result<Vec<_>, _>>().unwrap()
    }

    /// A range merge over three one-block segments holding the same keys writes a region that
    /// reads back as the reference merge of the same segments.
    #[test]
    fn packed_range_merge_matches_reference_merge() {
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
            let segments = crate::close::merge::Segments {
                index,
                pins: pins.into_iter().map(|(blocks, pin)| (*blocks.start(), pin)).collect(),
            };
            let merging = || {
                raw::paged::Source::Merged(crate::close::merge::Merged {
                    segments: &segments,
                    entry: &entry,
                    from: 32,
                    allowance,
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
            let packed = file::packed::Packed::try_new(
                directory.path(),
                &bytes,
                binding.domain(),
                0,
                output.as_file_mut(),
            )
            .unwrap();
            let packed = packed
                .train_keys(|sampling| {
                    sampling.region(
                        file::payload_kind(&kind()),
                        file::domain(&kind(), &range),
                        merging(),
                    )
                })
                .unwrap();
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
