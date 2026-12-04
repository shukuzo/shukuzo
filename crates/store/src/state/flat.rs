//! The flat row of a key: its value at the drained block or its deletion, the block that wrote it
//! and the file ranges in which the key was written. A read at any block gets the row once: its
//! value answers wherever its block is not after the read's, and otherwise its ranges name the file
//! holding the version.

use core::ops::RangeInclusive;
use shukuzo_core::merkle::StorageBytes;

use parity_scale_codec::{Compact, Decode as _, Encode as _};
use redb::ReadableTable as _;

use crate::StoreError;

/// The encoding of the flat rows in the state database.
pub(crate) const LAYOUT: u32 = 1;

/// The version of the fields kept files derive, [`crate::store::FLAT_ROWS`]'s value.
pub(crate) const VERSION: u32 = 1;

/// The encoding of no ranges: a zero count.
const NONE: &[u8] = &[0];
const PRESENT: u8 = 1;
const HASHED: u8 = 2;
const PRESENT_HASHED: u8 = PRESENT | HASHED;

/// A write transaction's main and child flat tables.
pub(crate) struct Tables<'transaction> {
    /// The main trie's rows by key.
    pub main: redb::Table<'transaction, &'static [u8], Row<'static>>,
    /// The child tries' rows by prefixed child storage key and key.
    pub children: redb::Table<'transaction, (&'static [u8], &'static [u8]), Row<'static>>,
}

/// A key's flat row. A deleted key keeps its row, without a value, while kept files hold its
/// history, so a read before the deletion finds its earlier versions from the row alone.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Row<'bytes> {
    /// The value with its `hashed` fact, or `None` for a deletion.
    pub value: Option<StorageBytes<&'bytes [u8]>>,
    /// The block that wrote the value or the deletion, or the block of the state the store
    /// imported where that state supplied it.
    pub block: u32,
    /// [`Ranges`]' encoding.
    pub ranges: &'bytes [u8],
}

impl<'bytes> Row<'bytes> {
    #[expect(
        clippy::large_types_passed_by_value,
        reason = "the value is Copy and callers pass the one they hold or build at the call"
    )]
    pub(crate) fn new(
        value: Option<StorageBytes<&'bytes [u8]>>,
        block: u32,
        ranges: &'bytes Ranges,
    ) -> Self {
        Self { value, block, ranges: &ranges.0 }
    }

    /// The row of `value` written at `block` in no file range: a key the imported state at
    /// `block` supplies.
    #[expect(
        clippy::large_types_passed_by_value,
        reason = "callers in many modules build the value at the call"
    )]
    pub(crate) fn at(value: Option<StorageBytes<&'bytes [u8]>>, block: u32) -> Self {
        Self { value, block, ranges: NONE }
    }

    /// The runs of consecutive file ranges in which the key was written, ascending.
    pub(crate) fn runs(&self) -> impl Iterator<Item = RangeInclusive<u32>> + use<'bytes> {
        decode_runs(self.ranges)
    }

    /// The greatest file range at or before `range` in which the key was written.
    pub(crate) fn latest(&self, range: u32) -> Option<u32> {
        self.runs()
            .take_while(|run| *run.start() <= range)
            .last()
            .map(|run| (*run.end()).min(range))
    }

    /// The least file range at or after `range` in which the key was written.
    pub(crate) fn next(&self, range: u32) -> Option<u32> {
        self.runs().find(|run| *run.end() >= range).map(|run| (*run.start()).max(range))
    }

    fn decode<const CHECK: bool>(
        mut data: &'bytes [u8],
    ) -> Result<Self, parity_scale_codec::Error> {
        let (&flags, rest) = data.split_first().ok_or("a flat row's flags")?;
        let (block, rest) = rest.split_first_chunk::<4>().ok_or("a flat row's block")?;
        let block = u32::from_le_bytes(*block);
        if !CHECK && let Some((&0, value_bytes)) = rest.split_first() {
            let value = if flags & PRESENT != 0 {
                Some(StorageBytes { hashed: flags & HASHED != 0, bytes: value_bytes })
            } else {
                None
            };
            return Ok(Self { value, block, ranges: NONE });
        }
        data = rest;
        let start = data;
        let count = Compact::<u32>::decode(&mut data)?.0;
        let mut end: Option<u32> = None;
        for _ in 0..count {
            let first = Compact::<u32>::decode(&mut data)?.0;
            let more = Compact::<u32>::decode(&mut data)?.0;
            if CHECK {
                if end.is_some_and(|end| first <= end.saturating_add(1)) {
                    return Err(parity_scale_codec::Error::from(
                        "flat row runs overlap or are adjacent",
                    ));
                }
                end = Some(first.checked_add(more).ok_or("flat row run overflows")?);
            }
        }
        if CHECK {
            match flags {
                PRESENT | PRESENT_HASHED => {}
                0 if data.is_empty() => {}
                _ => {
                    return Err(parity_scale_codec::Error::from(
                        "a flat row has invalid flags or a deletion has value bytes",
                    ));
                }
            }
        }
        let ranges = start.get(..start.len() - data.len()).ok_or("a flat row's ranges")?;
        let value = if flags & PRESENT != 0 {
            Some(StorageBytes { hashed: flags & HASHED != 0, bytes: data })
        } else {
            None
        };
        Ok(Self { value, block, ranges })
    }

    fn encode(&self) -> Vec<u8> {
        let flags = match self.value {
            Some(StorageBytes { hashed: true, bytes: _ }) => PRESENT_HASHED,
            Some(StorageBytes { hashed: false, bytes: _ }) => PRESENT,
            None => 0,
        };
        #[expect(clippy::disallowed_methods, reason = "a deletion stores no value bytes")]
        let value = self.value.map_or(&[][..], |value| value.bytes);
        let mut bytes = Vec::with_capacity(1 + 4 + self.ranges.len() + value.len());
        bytes.push(flags);
        bytes.extend_from_slice(&self.block.to_le_bytes());
        bytes.extend_from_slice(self.ranges);
        bytes.extend_from_slice(value);
        bytes
    }
}

impl redb::Value for Row<'_> {
    type SelfType<'bytes>
        = Row<'bytes>
    where
        Self: 'bytes;
    type AsBytes<'row>
        = Vec<u8>
    where
        Self: 'row;

    fn fixed_width() -> Option<usize> {
        None
    }

    fn from_bytes<'bytes>(data: &'bytes [u8]) -> Row<'bytes>
    where
        Self: 'bytes,
    {
        // reason: redb Value receives only bytes produced by this type's as_bytes.
        Row::decode::<false>(data).expect("redb stores only admitted or locally encoded flat rows")
    }

    fn as_bytes<'value, 'bytes: 'value>(value: &'value Row<'bytes>) -> Vec<u8>
    where
        Self: 'bytes,
    {
        value.encode()
    }

    fn type_name() -> redb::TypeName {
        redb::TypeName::new("shukuzo::state::flat::Row")
    }
}

/// Validates the stored representation before the typed tables can be read.
pub(crate) fn admit(data: &[u8]) -> Result<(), StoreError> {
    let Ok(_) = Row::decode::<true>(data) else { return Err(StoreError::MalformedRecord) };
    Ok(())
}

fn decode_runs(mut ranges: &[u8]) -> impl Iterator<Item = RangeInclusive<u32>> {
    // reason: a row's ranges are only ever its own encoding, which decoding checked.
    let count = Compact::<u32>::decode(&mut ranges).expect("a stored run count").0;
    let count = usize::try_from(count).expect("a run count fits in usize");
    core::iter::repeat_with(move || {
        // reason: as above.
        let first = Compact::<u32>::decode(&mut ranges).expect("a stored run start").0;
        let more = Compact::<u32>::decode(&mut ranges).expect("a stored run length").0;
        first..=first + more
    })
    .take(count)
}

/// File ranges as SCALE runs of consecutive range numbers: a `Compact` count, then each run's
/// first range and its length less one, ascending. A key written in every range since its first
/// costs one run.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Ranges(Vec<u8>);

impl Ranges {
    /// The runs of `ranges`, ascending and each at least one range from the next.
    pub(crate) fn of(ranges: impl Iterator<Item = RangeInclusive<u32>>) -> Self {
        let mut joined: Vec<RangeInclusive<u32>> = Vec::new();
        for run in ranges {
            match joined.last_mut() {
                Some(last) if last.end().checked_add(1) == Some(*run.start()) => {
                    *last = *last.start()..=*run.end();
                }
                _ => joined.push(run),
            }
        }
        let mut bytes = Vec::new();
        let count = u32::try_from(joined.len()).expect("a row holds fewer than 2^32 runs");
        Compact(count).encode_to(&mut bytes);
        for run in joined {
            Compact(*run.start()).encode_to(&mut bytes);
            Compact(run.end() - run.start()).encode_to(&mut bytes);
        }
        Self(bytes)
    }

    /// `row`'s ranges with `range` added.
    pub(crate) fn with(row: Option<&Row<'_>>, range: u32) -> Self {
        let held = row.into_iter().flat_map(Row::runs);
        let mut added = Some(range..=range);
        let mut merged = Vec::new();
        for run in held {
            if let Some(single) = added.take_if(|single| single.start() <= run.end())
                && !run.contains(single.start())
            {
                merged.push(single);
            }
            merged.push(run);
        }
        merged.extend(added);
        Self::of(merged.into_iter())
    }

    /// `row`'s ranges without `range`.
    pub(crate) fn without(row: &Row<'_>, range: u32) -> Self {
        Self::of(row.runs().flat_map(|run| split(run, range)))
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.0 == [0]
    }
}

/// `run` without `range`: the parts of it below and above `range`.
fn split(run: RangeInclusive<u32>, range: u32) -> impl Iterator<Item = RangeInclusive<u32>> {
    let below =
        if *run.start() < range { Some(*run.start()..=(*run.end()).min(range - 1)) } else { None };
    let above =
        if *run.end() > range { Some((*run.start()).max(range + 1)..=*run.end()) } else { None };
    let parts = if run.contains(&range) { [below, above] } else { [Some(run), None] };
    parts.into_iter().flatten()
}

/// Whether a row a scan of `state` or `children` yields is not a deletion; a failed read passes,
/// so the scan returns its error.
pub(crate) fn present<K: redb::Key + 'static>(
    row: &Result<
        (redb::AccessGuard<'_, K>, redb::AccessGuard<'_, Row<'static>>),
        redb::StorageError,
    >,
) -> bool {
    !row.as_ref().is_ok_and(|(_, value)| value.value().value.is_none())
}

/// Writes a drained generation's newest version of `key`: `value`, or its deletion, at `block`,
/// with `range`, the file range holding the generation, among the key's ranges. Returns whether
/// the key held a value before.
pub(crate) fn write<K: redb::Key + 'static>(
    table: &mut redb::Table<'_, K, Row<'static>>,
    key: &K::SelfType<'_>,
    value: Option<&StorageBytes<&[u8]>>,
    block: u32,
    range: u32,
) -> Result<bool, StoreError> {
    let (before, ranges) = match table.get(key)? {
        Some(row) => {
            let row = row.value();
            (row.value.is_some(), Ranges::with(Some(&row), range))
        }
        None => (false, Ranges::with(None, range)),
    };
    let _ = table.insert(key, Row::new(value.copied(), block, &ranges))?;
    Ok(before)
}

/// Writes `key`'s row again with its value, at the block and ranges `change` derives from the
/// row, or from no row; `change` answering `None` leaves the row as it is. The value is copied
/// once, to release the table's borrow. A deleted key left with no range loses its row.
fn rewrite<K: redb::Key + 'static>(
    table: &mut redb::Table<'_, K, Row<'static>>,
    key: &K::SelfType<'_>,
    change: impl FnOnce(Option<&Row<'_>>) -> Option<(u32, Ranges)>,
) -> Result<(), StoreError> {
    let (value, block, ranges) = {
        let guard = table.get(key)?;
        let row = guard.as_ref().map(redb::AccessGuard::value);
        let Some((block, ranges)) = change(row.as_ref()) else { return Ok(()) };
        let value = row.and_then(|row| row.value).map(StorageBytes::into_owned);
        (value, block, ranges)
    };
    if value.is_none() && ranges.is_empty() {
        let _ = table.remove(key)?;
    } else {
        let _ = table
            .insert(key, Row::new(value.as_ref().map(StorageBytes::as_slice), block, &ranges))?;
    }
    Ok(())
}

/// Joins file range `range`, where history the drain never applied wrote `key`, to the key's
/// ranges. A key without a row gains a deleted one at `block`, the imported state's block, so a
/// read below it takes the key's ranges and a read from it on finds the key absent.
pub(crate) fn join<K: redb::Key + 'static>(
    table: &mut redb::Table<'_, K, Row<'static>>,
    key: &K::SelfType<'_>,
    block: u32,
    range: u32,
) -> Result<(), StoreError> {
    rewrite(table, key, |row| match row {
        Some(row) if row.latest(range) == Some(range) => None,
        Some(row) => Some((row.block, Ranges::with(Some(row), range))),
        None => Some((block, Ranges::with(None, range))),
    })
}

/// Drops file range `range`, whose kept files no longer hold `key`, from the key's ranges. A
/// deleted key left with none loses its row: no kept file holds its history. A key whose row no
/// longer names the range, or that has none left, was forgotten by a pruning pass whose chain
/// database commit a crash lost, which the next pass repeats.
pub(crate) fn forget<K: redb::Key + 'static>(
    table: &mut redb::Table<'_, K, Row<'static>>,
    key: &K::SelfType<'_>,
    range: u32,
) -> Result<(), StoreError> {
    rewrite(table, key, |row| {
        let row = row.filter(|row| row.runs().any(|run| run.contains(&range)))?;
        Some((row.block, Ranges::without(row, range)))
    })
}

#[cfg(test)]
mod tests {
    use crate::state::flat::{Ranges, Row};
    use redb::Value as _;
    use shukuzo_core::merkle::StorageBytes;

    mod reads;
    mod scans;

    impl Ranges {
        /// Ascending ranges, each once.
        pub(crate) fn ascending(ranges: impl IntoIterator<Item = u32>) -> Self {
            Self::of(ranges.into_iter().map(|range| range..=range))
        }
    }

    fn row(ranges: &Ranges) -> Row<'_> {
        Row::new(Some(StorageBytes::hashed(b"value")), 7, ranges)
    }

    #[test]
    fn rows_round_trip_their_value_block_and_ranges() {
        let ranges = Ranges::ascending([1, 2, 3, 9, 4_000]);
        for value in
            [None, Some(StorageBytes::inline(&b""[..])), Some(StorageBytes::hashed(&b"value"[..]))]
        {
            let written = Row::new(value, 8_874_495, &ranges);
            let bytes = Row::as_bytes(&written);
            assert_eq!(Row::from_bytes(&bytes), written);
        }
        let runs = row(&ranges).runs().collect::<Vec<_>>();
        assert_eq!(runs, [1..=3, 9..=9, 4_000..=4_000]);
        assert_eq!(Ranges::ascending([]).0, [0]);
        assert!(Ranges::ascending([]).is_empty());
    }

    #[test]
    fn a_key_written_in_every_range_costs_one_run() {
        let mut ranges = Ranges::with(None, 2_166);
        for range in 2_167..2_300 {
            ranges = Ranges::with(Some(&row(&ranges)), range);
        }
        let whole = 2_166..=2_299;
        assert_eq!(row(&ranges).runs().collect::<Vec<_>>(), [whole]);
        // A count, two bytes of first range and two of length.
        assert_eq!(ranges.0.len(), 5);
        let written = Row::as_bytes(&row(&Ranges::with(None, 2_166)));
        assert_eq!(written.len(), 1 + 4 + 1 + 2 + 1 + b"value".len());
    }

    #[test]
    fn ranges_join_split_and_select() {
        let ranges = Ranges::ascending([3, 5, 6, 10]);
        let held = row(&ranges);
        assert_eq!(held.latest(2), None);
        assert_eq!(held.latest(3), Some(3));
        assert_eq!(held.latest(4), Some(3));
        assert_eq!(held.latest(6), Some(6));
        assert_eq!(held.latest(9), Some(6));
        assert_eq!(held.latest(u32::MAX), Some(10));
        assert_eq!(held.next(0), Some(3));
        assert_eq!(held.next(4), Some(5));
        assert_eq!(held.next(6), Some(6));
        assert_eq!(held.next(7), Some(10));
        assert_eq!(held.next(11), None);
        for (added, expected) in [
            (4, vec![3..=6, 10..=10]),
            (0, vec![0..=0, 3..=3, 5..=6, 10..=10]),
            (5, vec![3..=3, 5..=6, 10..=10]),
            (11, vec![3..=3, 5..=6, 10..=11]),
            (20, vec![3..=3, 5..=6, 10..=10, 20..=20]),
        ] {
            let with = Ranges::with(Some(&held), added);
            assert_eq!(row(&with).runs().collect::<Vec<_>>(), expected, "{added}");
        }
        for (removed, expected) in [
            (5, vec![3..=3, 6..=6, 10..=10]),
            (6, vec![3..=3, 5..=5, 10..=10]),
            (4, vec![3..=3, 5..=6, 10..=10]),
            (10, vec![3..=3, 5..=6]),
        ] {
            let without = Ranges::without(&held, removed);
            assert_eq!(row(&without).runs().collect::<Vec<_>>(), expected, "{removed}");
        }
        let one = Ranges::ascending([4]);
        assert!(Ranges::without(&row(&one), 4).is_empty());
        let three = Ranges::ascending([4, 5, 6]);
        assert_eq!(
            row(&Ranges::without(&row(&three), 5)).runs().collect::<Vec<_>>(),
            [4..=4, 6..=6]
        );
    }
}
